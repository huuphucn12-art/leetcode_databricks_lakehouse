import os
import sys
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import NotebookTask, Source, Task, TaskDependency

w = WorkspaceClient(
    host=os.getenv("DATABRICKS_SERVER_HOSTNAME"),
    client_id=os.getenv("DATABRICKS_CLIENT_ID"),
    client_secret=os.getenv("DATABRICKS_CLIENT_SECRET"),
)
u = w.current_user.me()
user_email = "huuphuc.n12@gmail.com"

notebook_1 = f"/Workspace/Users/{user_email}/.bundle/leetproject/prod/files/src/setup/define_catalog_schema_volume"
notebook_2 = f"/Workspace/Users/{user_email}/.bundle/leetproject/prod/files/src/setup/define_bronze_schema"
notebook_3 = f"/Workspace/Users/{user_email}/.bundle/leetproject/prod/files/src/setup/define_silver_schema"
notebook_4 = f"/Workspace/Users/{user_email}/.bundle/leetproject/prod/files/src/setup/define_gold_schem"

j = w.jobs.create(
    name="Pipeline Setup Catalog-Schema-Volume",
    tasks=[
        Task(
            task_key="Task_Notebook_1",
            notebook_task=NotebookTask(
                notebook_path=notebook_1, source=Source("WORKSPACE")
            ),
        ),
        Task(
            task_key="Task_Notebook_2",
            depends_on=[TaskDependency(task_key="Task_Notebook_1")],
            notebook_task=NotebookTask(
                notebook_path=notebook_2, source=Source("WORKSPACE")
            ),
        ),
        Task(
            task_key="Task_Notebook_3",
            depends_on=[TaskDependency(task_key="Task_Notebook_2")],
            notebook_task=NotebookTask(
                notebook_path=notebook_3, source=Source("WORKSPACE")
            ),
        ),
        Task(
            task_key="Task_Notebook_4",
            depends_on=[TaskDependency(task_key="Task_Notebook_3")],
            notebook_task=NotebookTask(
                notebook_path=notebook_4, source=Source("WORKSPACE")
            ),
        ),
    ],
)
print("Đang kích hoạt chạy Job trên Databricks...")
run_response = w.jobs.run_now(job_id=j.job_id)
run_id = run_response.run_id
print(f"Job đang chạy với Run ID: {run_id}")

print("Đang đợi Job hoàn thành (quá trình này có thể mất vài phút)...")
run_result = w.jobs.wait_get_run_job_terminated_or_skipped(run_id=run_id)

state = run_result.state
if state.result_state.value == "SUCCESS":
    print(f"🎉 Chúc mừng! Task đã chạy THÀNH CÔNG trên Databricks.")
    sys.exit(0)
else:
    print(f"❌ Task thất bại. Trạng thái: {state.result_state.value}")
    print(f"Lý do lỗi: {state.life_cycle_state.value}")
    sys.exit(1)
