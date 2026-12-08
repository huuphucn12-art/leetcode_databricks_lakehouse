def process_stg_mart_sub_diff(connection):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REPLACE TABLE mart_submission_difficulty AS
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
        print(" ===== Successfully create Mart Submission Difficulty view =====\n")
    except:
        print(" !!! Error while create Mart Submission Difficulty view\n")