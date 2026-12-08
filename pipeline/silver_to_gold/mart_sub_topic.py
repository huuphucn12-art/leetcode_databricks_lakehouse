def process_stg_mart_sub_topic(connection):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REPLACE TABLE mart_submission_topic AS
                SELECT 
                    s.sub_id,
                    s.question_id,
                    q.question_title,
                    s.sub_date,
                    s.status_display,
                    t2.topic_tag,
                    q.difficulty,
                    s.runtime_ms,
                    s.memory_mb
                FROM dim_submission as s
                LEFT JOIN dim_topic as t1
                ON s.question_id = t1.question_id
                LEFT JOIN dim_question as q
                ON s.question_id = q.question_id
                CROSS JOIN LATERAL EXPLODE_OUTER(t1.topic_tag) AS t2(topic_tag)
            """
            cursor.execute(query)   
        print(" ===== Successfully create Mart Submission Topic view =====\n")
    except:
        print(" !!! Error while create Mart Submission Topic view\n")