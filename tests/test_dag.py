import threading

from datapulse.orchestration.dag import DAG, Task


def test_runs_in_dependency_order_and_in_parallel():
    order, lock = [], threading.Lock()

    def step(name):
        def fn():
            with lock:
                order.append(name)
            return name

        return fn

    dag = DAG("t")
    dag.add(Task("a", step("a")))
    dag.add(Task("b", step("b")))
    dag.add(Task("c", step("c"), deps=["a", "b"]))
    dag.add(Task("d", step("d"), deps=["c"]))
    results = dag.run(max_workers=2)
    assert all(r.status == "success" for r in results.values())
    assert order.index("c") > max(order.index("a"), order.index("b")) and order[-1] == "d"


def test_retries_then_succeeds():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("transient")
        return "ok"

    dag = DAG("t")
    dag.add(Task("flaky", flaky, retries=3, retry_delay=0))
    res = dag.run()["flaky"]
    assert res.status == "success" and res.attempts == 3


def test_failure_skips_downstream_but_not_siblings():
    dag = DAG("t")
    dag.add(Task("bad", lambda: 1 / 0))
    dag.add(Task("good", lambda: "ok"))
    dag.add(Task("after_bad", lambda: "x", deps=["bad"]))
    dag.add(Task("final", lambda: "x", deps=["after_bad", "good"]))
    res = dag.run()
    assert res["bad"].status == "failed" and "ZeroDivisionError" in res["bad"].error
    assert res["good"].status == "success"
    assert res["after_bad"].status == "skipped" and res["final"].status == "skipped"
