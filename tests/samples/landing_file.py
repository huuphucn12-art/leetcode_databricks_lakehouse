from databricks.sdk.runtime import dbutils


def get_dir(catalog: str, schema: str, volume: str, folder_name: str) -> str:
    return f"/Volumes/{catalog}/{schema}/{volume}/{folder_name}"


def get_folder_landing(
    catalog: str, schema: str, volume: str, folder_name: str
) -> bool:
    folder_path = get_dir(catalog, schema, volume, folder_name)
    message = ""
    try:
        dbutils.fs.ls(folder_path)
    except Exception:
        message = f"Folder {folder_name} in {catalog}.{schema} is not valid"
        return False, message
    return True, message
