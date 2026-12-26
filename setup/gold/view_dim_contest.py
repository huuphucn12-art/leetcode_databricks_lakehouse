def process_view_contest_information(connection, path, logger):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REPLACE VIEW dim_contest AS 
                SELECT 
                    contest_id,
                    contest_title_slug,
                    contest_title,
                    start_time,
                    question_id,
                    credit
                FROM delta.`{path}`
            """
            cursor.execute(query)
        logger.info("Successfully create dim_contest view\n")
    except Exception as e:
        raise Exception(f" !!! Error while update dim_contest view\n, {e}")
        