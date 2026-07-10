SELECT

    machine_id,

    avgMerge(avg_probability) AS avg_probability,

    maxMerge(max_probability) AS max_probability,

    countMerge(total_predictions) AS total_predictions,

    maxMerge(last_prediction) AS last_prediction

FROM machine_health

GROUP BY machine_id

ORDER BY avg_probability DESC;


SELECT

    hour,

    countMerge(total_records) AS records,

    sumMerge(total_failures) AS failures,

    avgMerge(avg_probability) AS avg_probability

FROM hourly_metrics

GROUP BY hour

ORDER BY hour;

SELECT

    machine_id,

    sumMerge(critical_alerts) AS critical,

    sumMerge(warning_alerts) AS warning,

    countMerge(total_alerts) AS total

FROM alert_statistics

GROUP BY machine_id

ORDER BY critical DESC;

