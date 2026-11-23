from databricks.sdk.runtime import dbutils

catalog = "leetprod"
volume = "storage"

def get_dir(schema: str, folder_name: str) -> str:
    return f"/Volumes/{catalog}/{schema}/{volume}/{folder_name}"


def get_folder_landing(schema: str, folder_name: str) -> bool:
    folder_path = get_dir(schema, folder_name)
    message = ""
    try:
        dbutils.fs.ls(folder_path)
    except Exception:
        message = f"Folder {folder_name} is not valid"
        return False, message
    return True, message