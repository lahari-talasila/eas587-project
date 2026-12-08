-- Live ai_query demo for the presentation (about 5 seconds).
-- Open SQL Editor (or a notebook cell starting with %sql), pick the Serverless Starter Warehouse, paste, run.
-- Change the airport and date in the WHERE clause to demo another day from gold_ai_disruption_labels.
-- If your workspace lists a different chat model under Serving, replace the endpoint name below.

SELECT
  Origin,
  FlightDate,
  facts,                               -- what the LLM is given: only numbers from our own Gold tables
  parsed.primary_driver,
  parsed.confidence,
  parsed.explanation,
  parsed.evidence_used
FROM (
  SELECT
    Origin, FlightDate, facts,
    from_json(
      ai_query(
        'databricks-meta-llama-3-3-70b-instruct',
        concat('You are an airline operations analyst. Classify the main driver of this airport''s delay spike using only the facts below. Domain notes, in order of priority: (1) If the carrier with the most cancellations nationwide is also the hardest-hit carrier at this airport, and the whole U.S. had a bad day, that airline''s own operational or IT failure is the most likely driver, even if there was some weather. (2) Airlines code most storm delays as ''national air system'' or ''late-arriving aircraft'', not as ''weather'', so a small weather share does NOT rule weather out: if thunder, fog, snow or heavy rain was observed at the airport and this airport was much worse than the national rate, choose the matching weather category. (3) If the national late rate is almost as high as this airport''s, choose national_airspace_congestion. (4) Choose cascade_from_upstream_delays only when the local weather was calm and late-arriving aircraft is the largest cause. (5) If the facts conflict, use ''unclear''. In known_event, name a real-world event on this date only if you are confident it happened (for example a named storm or a widely reported outage); otherwise write ''none''. Keep explanation under 40 words. Facts: ', facts),
        responseFormat => '{"type": "json_schema", "json_schema": {"name": "answer", "schema": {"type": "object", "additionalProperties": false, "required": ["primary_driver", "confidence", "known_event", "explanation", "evidence_used"], "properties": {"primary_driver": {"type": "string", "enum": ["local_thunderstorms", "winter_weather", "tropical_storm_or_hurricane", "fog_or_low_visibility", "airline_operational_or_IT_failure", "national_airspace_congestion", "cascade_from_upstream_delays", "unclear"]}, "confidence": {"type": "string", "enum": ["low", "medium", "high"]}, "known_event": {"type": "string"}, "explanation": {"type": "string"}, "evidence_used": {"type": "array", "items": {"type": "string"}}}}, "strict": true}}'
      ),
      'primary_driver STRING, confidence STRING, known_event STRING, explanation STRING, evidence_used ARRAY<STRING>'
    ) AS parsed
  FROM workspace.eas587.ai_disruption_facts
  WHERE Origin = 'ATL' AND FlightDate = DATE'2024-07-19'
);
