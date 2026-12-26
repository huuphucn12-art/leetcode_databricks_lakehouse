def process_view_question_daily(connection,path,logger):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REPLACE VIEW dim_daily AS
                SELECT 
                    question_id,
                    date
                FROM delta.`{path}`
            """
            cursor.execute(query)
        logger.info("Successfully create dim_daily view\n")
    except Exception as e:
        raise Exception(f" !!! Error while update dim_daily view\n, {e}")
        