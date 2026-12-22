"""Kiểm thử bộ lập lịch (pipeline/lich_chay.py) và DAG Airflow (orchestration/airflow/) - không cần Spark / Airflow."""

import importlib.util
import os
import signal
import sys
import types

import pytest

from pipeline import lich_chay, run_pipeline

DAG_FILE = os.path.join(os.path.dirname(__file__), "..", "..", "orchestration", "airflow", "clinical_data_gov_dag.py")


@pytest.fixture
def giu_tin_hieu():
    """main() đặt bộ xử lý SIGTERM / SIGINT: trả lại như cũ sau mỗi test."""
    cu = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    lich_chay._DUNG = False
    yield
    for s, h in cu.items():
        signal.signal(s, h)
    lich_chay._DUNG = False


def test_lich_chay_dung_so_lan_va_chi_chay_khi_co_moi(monkeypatch, giu_tin_hieu):
    goi = []
    monkeypatch.setattr(run_pipeline, "chay", lambda **kw: goi.append(kw))
    assert lich_chay.main(["--so-lan", "3", "--moi-phut", "0"]) == 0
    assert len(goi) == 3 and all(kw["chi_khi_co_moi"] for kw in goi)


def test_mot_lan_chay_loi_khong_lam_dung_lich(monkeypatch, giu_tin_hieu):
    goi = []

    def chay(**kw):
        goi.append(kw)
        if len(goi) == 1:
            raise RuntimeError("Spark sập")

    monkeypatch.setattr(run_pipeline, "chay", chay)
    assert lich_chay.main(["--so-lan", "2", "--moi-phut", "0"]) == 0
    assert len(goi) == 2


def test_sigterm_dung_sau_lan_kiem_tra_hien_tai(monkeypatch, giu_tin_hieu):
    goi = []

    def chay(**kw):
        goi.append(kw)
        os.kill(os.getpid(), signal.SIGTERM)          # vd. docker stop trong lúc đang chạy

    monkeypatch.setattr(run_pipeline, "chay", chay)
    assert lich_chay.main(["--moi-phut", "0"]) == 0   # --so-lan 0 = chạy mãi, chỉ dừng nhờ tín hiệu
    assert len(goi) == 1


def _airflow_gia(monkeypatch):
    """Bản Airflow tối thiểu: ghi lại các task và phụ thuộc để kiểm tra cấu trúc DAG."""
    class DAG:
        hien_tai = None

        def __init__(self, dag_id, **kw):
            self.dag_id, self.kw, self.tasks = dag_id, kw, []

        def __enter__(self):
            DAG.hien_tai = self
            return self

        def __exit__(self, *_):
            DAG.hien_tai = None

    class BashOperator:
        def __init__(self, task_id, bash_command, **kw):
            self.task_id, self.bash_command, self.kw, self.sau = task_id, bash_command, kw, []
            DAG.hien_tai.tasks.append(self)

        def __rshift__(self, khac):
            self.sau.append(khac)
            return khac

    for ten, thuoc_tinh in {"airflow": {}, "airflow.sdk": {"DAG": DAG}, "airflow.providers": {},
                            "airflow.providers.standard": {}, "airflow.providers.standard.operators": {},
                            "airflow.providers.standard.operators.bash": {"BashOperator": BashOperator}}.items():
        monkeypatch.setitem(sys.modules, ten, types.SimpleNamespace(**thuoc_tinh))


def test_dag_airflow_bo_qua_khi_khong_co_viec(monkeypatch):
    _airflow_gia(monkeypatch)
    spec = importlib.util.spec_from_file_location("dag_thu", DAG_FILE)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    dag = mod.dag
    assert dag.dag_id == "clinical_data_gov_pipeline"
    assert dag.kw["catchup"] is False and dag.kw["max_active_runs"] == 1
    ten = [t.task_id for t in dag.tasks]
    assert ten == ["kiem_tra_co_viec", "bat_dau_lan_chay", "chuyen_doi_nguon", "raw_sang_standardized",
                   "standardized_sang_ai_ready", "hoan_tat", "ket_thuc_lan_chay", "tom_tat_vi_pham"]
    for truoc, sau in zip(dag.tasks, dag.tasks[1:]):                  # chuỗi tuần tự, mỗi bước một task
        assert truoc.sau == [sau]
    task = dict(zip(ten, dag.tasks))
    # Mã thoát "không có việc" của DAG phải trùng với run_pipeline, nếu không task sẽ failed thay vì skipped
    assert task["kiem_tra_co_viec"].kw["skip_on_exit_code"] == run_pipeline.MA_KHONG_CO_VIEC
    assert "--chi-kiem-tra" in task["kiem_tra_co_viec"].bash_command
    # Bước nào lỗi thì lần chạy vẫn được chốt (FAILED) chứ không treo RUNNING
    assert task["ket_thuc_lan_chay"].kw["trigger_rule"] == "all_done"
    for t in ("chuyen_doi_nguon", "raw_sang_standardized", "standardized_sang_ai_ready", "hoan_tat"):
        assert "pipeline.tung_buoc" in task[t].bash_command and "bat_dau_lan_chay" in task[t].bash_command
