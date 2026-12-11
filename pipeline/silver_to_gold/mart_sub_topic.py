import sys

def process_stg_mart_sub_topic(connection, logger):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REFRESH MATERIALIZED VIEW mart_submission_topic AS 
                SELECT 
                    s.sub_id,
                    s.question_id,
                    q.question_title,
                    s.sub_date,
                    s.status_display,
                    t.topic_tag,
                    q.difficulty,
                    s.runtime_ms,
                    s.memory_mb
                FROM dim_submission as s
                LEFT JOIN dim_topic as t
                ON s.question_id = t.question_id
                LEFT JOIN dim_question as q
                ON s.question_id = q.question_id
            """
            cursor.execute(query)   
        logger.info("Successfully create Mart Submission Topic MV view\n")
    except Exception as e:
        logger.error(f" !!! Error while create Mart Submission Topic MV view\n, {e}")
        sys.exit()