
def stg_mart_sub_topic(connection):
    with connection.cursor() as cursor:
        query = f"""
            CREATE OR REPLACE TABLE mart_submission_topic AS
            SELECT 
                s.question_id,
                s.sub_date,
                s.status_display,
                t2.topic_tag
            FROM dim_submission as s
            LEFT JOIN dim_topic as t1
            ON s.question_id = t1.question_id
            CROSS JOIN LATERAL EXPLODE_OUTER(t1.topic_tag) AS t2(topic_tag)
        """
        cursor.execute(query)   
