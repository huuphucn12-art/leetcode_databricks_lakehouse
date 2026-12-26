def process_view_question_topic(connection,path, logger):
    try:
        with connection.cursor() as cursor:
            query = f"""
                CREATE OR REPLACE VIEW dim_topic AS
                SELECT 
                    question_id,
                    topic_tag
                FROM delta.`{path}`
            """
            cursor.execute(query)
        logger.info("Successfully create dim_topic view\n")
    except Exception as e:
        raise Exception(f" !!! Error while update dim_topic view\n, {e}")
        