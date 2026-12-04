raw_logs = LOAD '/input/clickstream/access.log'
USING TextLoader()
AS (line:chararray);

parsed_logs = FOREACH raw_logs GENERATE
    FLATTEN(REGEX_EXTRACT_ALL(line,
    '(\\S+) \\S+ \\S+ \\[([^]]+)\\] "([A-Z]+) ([^ ]+) [^"]+" (\\d{3}) \\d+ "([^"]+)"'
    )) AS (
        ip:chararray,
        timestamp:chararray,
        method:chararray,
        url:chararray,
        status:int,
        user_agent:chararray
    );

DUMP parsed_logs;
