def process_view_question_information(connection, path, logger):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REPLACE VIEW dim_question AS
                SELECT 
                    question_id,
                    question_frontend_id,
                    question_title,
                    question_title_slug,
                    category_title,
                    difficulty
                FROM delta.`{path}`            
            """
            cursor.execute(query)
        logger.info("Successfully create dim_question view\n")
    except Exception as e:
        raise Exception(f" !!! Error while update dim_question view\n, {e}")
        