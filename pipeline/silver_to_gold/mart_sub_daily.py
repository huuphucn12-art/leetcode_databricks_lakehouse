import sys

def process_stg_mart_sub_daily(connection, logger):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REFRESH MATERIALIZED VIEW mart_submission_daily AS 
                SELECT 
                    d.question_id,
                    d.date AS daily_date,
                    s.sub_id,
                    s.sub_date,
                    s.status_display,
                    q.question_title,
                    q.question_frontend_id
                FROM dim_daily as d
                LEFT JOIN dim_submission as s
                ON d.question_id = s.question_id
                LEFT JOIN dim_question as q
                ON d.question_id = q.question_id
            """
            cursor.execute(query)
        logger.info("Successfully update Mart Submission Daily MV view\n")
    except Exception as e:
        logger.error(f" !!! Error while update Mart Submission Daily MV view\n, {e}")
        sys.exit()