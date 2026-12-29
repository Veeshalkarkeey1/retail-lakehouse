def latest_update_state():
    pipeline = next(iter(w.pipelines.list_pipelines(
        filter="name LIKE '%retail_pipeline_test'")))
    updates = w.pipelines.list_updates(pipeline.pipeline_id, max_results=1).updates
    return updates[0].state.value


def run_pipeline(*flags):
    cmd = ["databricks", "bundle", "run", "retail", "-t", "test", *flags]
    if subprocess.run(cmd).returncode == 0:
        return
    # A new column cancels the update and Databricks restarts it: wait for that one
    for _ in range(80):
        time.sleep(30)
        state = latest_update_state()
        if state in ("COMPLETED", "FAILED", "CANCELED"):
            break
    print("Restarted update finished with state", state)
    if state != "COMPLETED":
        subprocess.run(cmd, check=True)
