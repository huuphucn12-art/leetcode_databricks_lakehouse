def process_view_submission_information(connection, path, logger):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REPLACE VIEW dim_submission AS 
                SELECT 
                    sub_id,question_id,
                    sub_date,language,
                    timestamp,status_display,
                    runtime_ms,memory_mb
                FROM delta.`{path}`            
            """
            cursor.execute(query)
        logger.info("Successfully create dim_submission view\n")
    except Exception as e:
        raise Exception(f" !!! Error while update dim_submission view\n, {e}")
        