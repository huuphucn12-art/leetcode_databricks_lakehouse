
def stg_mart_sub_daily_diff(connection):
    with connection.cursor() as cursor:
        query = f"""
            CREATE OR REPLACE TABLE mart_submission_daily_difficulty AS
            SELECT 
                s.question_id,
                s.sub_date,
                s.status_display,
                s.runtime_ms,
                s.memory_mb,
                q.difficulty,
                d.date as daily_date
            FROM dim_submission as s
            LEFT JOIN dim_question as q
            ON s.question_id = q.question_id
            LEFT JOIN dim_daily as d
            On s.question_id = d.question_id;
        """
        cursor.execute(query)
