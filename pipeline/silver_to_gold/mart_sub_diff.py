def process_stg_mart_sub_diff(connection,logger):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REFRESH MATERIALIZED VIEW mart_submission_difficulty CLUSTER BY AUTO AS 
                SELECT 
                    s.question_id,
                    s.sub_date,
                    s.status_display,
                    s.runtime_ms,
                    s.memory_mb,
                    q.difficulty
                FROM dim_submission as s
                LEFT JOIN dim_question as q
                ON s.question_id = q.question_id
            """
            cursor.execute(query)
        logger.info("Successfully update Mart Submission Difficulty MV view\n")
    except Exception as e:
        raise Exception(f" !!! Error while update Mart Submission Difficulty MV view\n, {e}")
