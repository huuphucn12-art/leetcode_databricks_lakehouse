def process_stg_mart_sub_contest(connection):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REPLACE TABLE mart_submission_contest AS
                WITH cte_flat_contest AS
                (
                    SELECT 
                        contest_id,
                        contest_title,
                        start_time,
                        quest.questionId as question_id,
                        quest.credit
                    FROM dim_contest
                    LATERAL VIEW EXPLODE_OUTER(questions) as quest
                )
                SELECT 
                    c.contest_id,
                    c.contest_title,
                    c.question_id,
                    c.credit,
                    c.start_time,
                    s.status_display
                FROM cte_flat_contest as c
                LEFT JOIN dim_submission as s
                ON c.question_id= s.question_id
            """
            cursor.execute(query)
        print(" ===== Successfully create Mart Submission Contest view =====\n")
    except:
        print(" !!! Error while create Mart Submission Contest view\n")