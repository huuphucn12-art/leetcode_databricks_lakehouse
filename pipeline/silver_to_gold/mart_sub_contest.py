def process_stg_mart_sub_contest(connection, logger):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REFRESH MATERIALIZED VIEW mart_submission_contest CLUSTER BY AUTO AS
                SELECT 
                    c.contest_title,
                    c.question_id,
                    c.credit,
                    c.start_time,
                    s.status_display
                FROM dim_contest as c
                LEFT JOIN dim_submission as s
                ON c.question_id = s.question_id
            """
            cursor.execute(query)
        logger.info("Successfully update Mart Submission Contest view\n")
    except Exception as e:
        raise Exception(f" !!! Error while update Mart Submission Contest view\n, {e}")
        