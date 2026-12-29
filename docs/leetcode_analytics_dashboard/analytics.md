# Leetcode analytics dashboard

The Streamlit dashboard provides three complementary views of LeetCode activity. Year, month, and topic filters help focus the analysis on a specific period or area of study. It reads the Gold `mart_submission_daily`, `mart_submission_contest`,`mart_submission_difficulty`, `mart_submission_topic` marterialized views.

The analytics application has three tabs:

- **Overview** — profile metrics, submission activity, error and difficulty breakdowns, topic activity, and contest question results.
- **Monthly performance** — a selected year/month view of performance score, daily practice pace, daily challenge completion, and topic spotlight.
- **Topic analysis** — mastery, effort versus acceptance, topic distribution and error rates, plus accepted-submission runtime and memory comparisons.

The available years are currently configured as `2027`, `2026` and `2025` in the dashboard code. Query results use Streamlit's five-minute data cache.



## Overview
![Overview](overview.png)

- **At-a-glance metrics:** total problems solved, acceptance rate, current and longest streaks, and contests participated in.
- **Activity heatmap:** shows submission activity over time to help identify consistent practice patterns and gaps.
- **Difficulty and attempt analysis:** compares problem volume across Easy, Medium, and Hard levels and shows the average number of failed attempts before acceptance.
- **Submission error distribution:** breaks down Wrong Answer, Time Limit, and Runtime Error submissions by difficulty.
- **Topic focus:** highlights practice intensity across selected topics over time.
- **Contest question status:** compares accepted and unsuccessful attempts across contest questions.

## Monthly Performance
![Monthly Performance](monthly_performance.png)
Select a year and month to review:

- **Performance score:** a composite index based on problem difficulty, submission optimization, and practice discipline.
- **Daily practice pace:** compares accepted solutions with total submissions for each day.
- **Daily coding challenge calendar:** tracks which daily challenges were completed during the selected month.
- **Core topic landscape:** compares acceptance rates for the most-practiced topics, with bubble size representing solved volume.

## Topic Analysis
![Topic Analysis](topic_analysis.png)

Select a year and at least three topics to explore:

- **Topic mastery radar:** compares the number of solved problems across selected topics.
- **Effort vs. success:** relates solved volume and total submissions to each topic's acceptance rate.
- **Topic distribution treemap:** shows practice volume by topic and uses color to represent average difficulty.
- **Error anatomy:** compares Wrong Answer, Time Limit, Memory Limit, and Runtime Error rates by topic.
- **Runtime vs. memory:** explores runtime and memory consumption across questions and topics.

Together, these views help identify practice consistency, topics that may need more attention, and changes in problem-solving efficiency over time.



