-- SILVER LAYER
-------------------------------------------
--- start with a base table, make it a dynamic table that will refresh when a downstream (leaf node?) calls for a refresh
create or replace dynamic table amplitude_base_dt
    target_lag = downstream
    warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
as
with unnest_amp_lvl1 as(
select
    split_part(filename,'_',2)::date as extract_date, --day of data from amplitude
    modified_time as load_time, --exact time loaded into the warehouse
    -- IDs & Core Identifiers
    json:"$insert_id"::STRING AS insert_id,

    --json:"$insert_key"::STRING AS insert_key, --all rows empty
    --json:uuid::STRING AS uuid, -- is present, but lets create our own instead
    --json:amplitude_id::BIGINT AS amplitude_id, --all rows empty
    --json:app::BIGINT AS app_id, -- constant Amplitude project ID (<AMPLITUDE_PROJECT_ID>)

    json:session_id::BIGINT AS session_id,
    json:event_id::BIGINT AS event_id,
    json:user_id::STRING AS email, -- renamed to email address
    json:device_id::STRING AS device_id, -- unique identifier for a users device
    json:amplitude_id::STRING AS amplitude_id, -- amplitude user id
    
    -- Event Details
    json:event_type::STRING AS event_type,

    --json:amplitude_event_type::STRING AS amplitude_event_type, -- always empty
    --json:data_type::STRING AS data_type, -- always event
    --json:is_attribution_event::BOOLEAN AS is_attribution_event, -- always empty
    
    -- Timestamps | keep all in silver layer, select one for gold layer
    json:event_time::TIMESTAMP_NTZ AS event_time, -- this will be the primary timestamp for the gold layer
    json:client_event_time::TIMESTAMP_NTZ AS client_event_time,
    json:client_upload_time::TIMESTAMP_NTZ AS client_upload_time,
    json:server_received_time::TIMESTAMP_NTZ AS server_received_time,
    json:server_upload_time::TIMESTAMP_NTZ AS server_upload_time,
    json:processed_time::TIMESTAMP_NTZ AS processed_time,
    --json:user_creation_time::TIMESTAMP_NTZ AS user_creation_time, //all rows empty
    
    -- Device & OS Info
    json:device_family::STRING AS device_family,
    json:device_type::STRING AS device_type,

    /*json:device_brand::STRING AS device_brand,
    json:device_manufacturer::STRING AS device_manufacturer,
    json:device_model::STRING AS device_model,
    json:device_carrier::STRING AS device_carrier,
    */ -- all these columns are null in our ~30k rows

    json:os_name::STRING AS os_name,
    json:os_version::STRING AS os_version,
    json:platform::STRING AS platform,
    json:library::STRING AS library,
    --json:idfa::STRING AS idfa, -- always empty
    --json:adid::STRING AS adid, -- always empty
    
    -- Location & Network
    json:ip_address::STRING AS ip_address,
    json:city::STRING AS city,
    json:region::STRING AS region,
    json:country::STRING AS country,
    json:dma::STRING AS dma, -- designated market area
    --json:location_lat::FLOAT AS location_lat, -- always null or 0
    --json:location_lng::FLOAT AS location_lng, -- always null or 0
    json:language::STRING AS language,
    
    -- Nested JSON Objects (Kept as VARIANT)
    --json:data AS data, -- not in scope
    json:event_properties AS event_properties,
    json:user_properties AS user_properties,
    --json:global_user_properties AS global_user_properties, always empty in current data
    --json:group_properties AS group_properties, -- empty JSON in all rows
    --json:groups AS groups, -- empty JSON in all rows
    --json:plan AS plan -- empty JSON in all rows
    
    
FROM --28969 rows on, 28969 rows uuid - distinct?
    amplitude_bronze)
select
    -- Hash keys, use the md5() function to create these, concat_ws puts a separator between values to prevent collisions, coalesce removes any nulls with 'empty' to prevent null poisoning
    md5(
        concat_ws('||',
            coalesce(event_id::string,'empty'), 
            coalesce(session_id::string,'empty'), 
            coalesce(amplitude_id,'empty')
            )
        ) as record_id,
    md5(
        concat_ws('||',
            coalesce(session_id::string,'empty'), 
            coalesce(amplitude_id,'empty')
            )
        ) as unique_session_id,
    md5(
        concat_ws('||',
            coalesce(city,'empty'),
            coalesce(country,'empty'),
            coalesce(region,'empty')
            )
        ) as location_id,
    md5(
        concat_ws('||',
            coalesce(device_type,'empty'), 
            coalesce(os_name,'empty'), 
            coalesce(platform,'empty')
            )
        ) as device_lookup_id,

    --- we probably don't need to hash these, but I'm going to for consistency and readability
    md5(
            coalesce(amplitude_id,'empty')
        ) as user_id,
    md5(
        event_properties:"[Amplitude] Page URL"::string
        ) as page_id,
    md5(
        coalesce(device_id,'empty')
        ) as device_key_id,
    
    -- all unnested data
    *
from unnest_amp_lvl1
-- some duplicates potentially due to retries, we're going to remove these using QUALIFY

qualify row_number() over (
    partition by record_id
    order by server_received_time desc
) = 1;
    ;


-- check that we have less rows
select
    count(1)
from amplitude_base_v;

drop table session; -- we dropped tables as you can't create a dynamic table if another table with the same name exists

-- this table contains session information
create or replace dynamic table session 
    target_lag = "1 day"
    warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
    refresh_mode = incremental
as
    select
        unique_session_id, -- primary key
        session_id, -- part of natural composite key
        min(event_time) as session_start,
        max(event_time) as session_end,
        count(event_id) as no_events,
        device_key_id, -- foreign key -> device table
        location_id, -- foreign key -> geography table
        user_id -- foreign key -> user table
    from amplitude_base_dt
        group by 
            unique_session_id,
            session_id,
            device_key_id, 
            location_id, 
            user_id
;

drop table users;

-- this table contains email and a join key
create or replace dynamic table users 
    target_lag = "1 day"
    warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
    refresh_mode = incremental
as
    select distinct
        user_id, --primary key
        email
    from amplitude_base_dt;

drop table geography;

-- this table contains geographical information
create or replace dynamic table geography 
    target_lag = "1 day"
    warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
    refresh_mode = incremental
as
    select distinct
        location_id, -- primary key
        city,
        country,
        region,
        dma
    from amplitude_base_dt;

drop table devices;

-- this table contains a list of all individual devices and a foreign key to the device lookup table
create or replace dynamic table devices 
    target_lag = "1 day"
    warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
    refresh_mode = incremental
as
    select distinct
        device_key_id, -- primary key
        device_lookup_id -- foreign key -> device_lookup
    from amplitude_base_dt;


create or replace dynamic table device_lookup
    target_lag = "1 day" 
    warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
    refresh_mode = incremental 
as
    select distinct
        device_lookup_id, -- primary key
        platform,
        os_version,
        device_family,
        device_type
    from amplitude_base_dt;

-- ~~create a unified table for event properties~~
-- actually, we will keep the event_properties as a degenerate dimension column, to avoid duplicating use of our primary key
-- we could still make the page table though!

-- note! the page counter min and max are different!
select 
    event_properties:"[Amplitude] Page URL"::string as url,
    min(event_properties:"[Amplitude] Page Counter"::int) as min_page_count,
    max(event_properties:"[Amplitude] Page Counter"::int) as max_page_count,
    
    -- Using ANY_VALUE() for the strings since we just need one of them
    ANY_VALUE(event_properties:"[Amplitude] Page Domain"::string) as domain,
    ANY_VALUE(event_properties:"[Amplitude] Page Path"::string) as path,
    ANY_VALUE(event_properties:"[Amplitude] Page Title"::string) as title
from amplitude_base_v
group by url

-- This filters the results down to only the URLs where the counters don't match
having min(event_properties:"[Amplitude] Page Counter"::int) <> max(event_properties:"[Amplitude] Page Counter"::int);

drop table pages;

create or replace dynamic table pages
    target_lag = "1 day"
    warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
    refresh_mode = incremental
as
    select
        md5(event_properties:"[Amplitude] Page URL"::string) as page_id, 
        event_properties:"[Amplitude] Page URL"::string as url,
        --max(event_properties:"[Amplitude] Page Counter"::int) as page_count, -- this changes!
        max(event_properties:"[Amplitude] Page Domain"::string) as domain,
        max(event_properties:"[Amplitude] Page Path"::string) as path,
        max(event_properties:"[Amplitude] Page Title"::string) as title,
        --max(event_properties:referrer::string) as referrer,
        --max(event_properties:referring_domain::string) as referrer_domain -- so does referrer, oops
    from amplitude_base_dt a
    group by url
;

drop table user_properties;

create or replace dynamic table user_properties
    target_lag = "1 day"
    warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
    refresh_mode = incremental
as
    with user_properties_unnested as (
        select distinct
            nullif(user_properties:initial_referrer::string, 'EMPTY') as initial_referrer,
            nullif(user_properties:initial_referring_domain::string, 'EMPTY') as initial_referring_domain,
            nullif(user_properties:initial_utm_campaign::string, 'EMPTY') as initial_utm_campaign,
            nullif(user_properties:initial_utm_medium::string, 'EMPTY') as initial_utm_medium,
            nullif(user_properties:initial_utm_source::string, 'EMPTY') as initial_utm_source
        from amplitude_base_dt
    )
    
    select
        md5(
            concat_ws('||',
                coalesce(initial_referrer, 'empty'),
                coalesce(initial_utm_campaign, 'empty'),
                coalesce(initial_utm_medium, 'empty'),
                coalesce(initial_utm_source, 'empty')
            )
        ) as user_properties_id,
        initial_referrer,
        initial_referring_domain,
        initial_utm_campaign,
        initial_utm_medium,
        initial_utm_source
    from user_properties_unnested;


--fact table
drop table events;

create or replace dynamic table events
    target_lag = "1 day"
    warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
    refresh_mode = incremental
as
    select
    -- rebuild hash keys from nests JSON
     md5(
            concat_ws('||',
                coalesce(
                    nullif(user_properties:initial_referrer::string, 'EMPTY'),
                    'empty'),
                coalesce(
                    nullif(user_properties:initial_utm_campaign::string, 'EMPTY'),
                    'empty'),
                coalesce(
                    nullif(user_properties:initial_utm_medium::string, 'EMPTY'),
                    'empty'),
                coalesce(
                    nullif(user_properties:initial_utm_source::string, 'EMPTY'),
                    'empty')
                )
        ) as user_properties_id,
    md5(event_properties:"[Amplitude] Page URL"::string) as page_id,

    -- hash keys we already created
    record_id,
    unique_session_id,

    -- timestamps
    event_time,
    processed_time,
    server_received_time,
    server_upload_time

    -- data
    ip_address,
    event_type,

    -- degenerate dimension (full event_properties JSON)
    event_properties

    -- pipeline metadata
    extract_date,
    load_time
    from amplitude_base_dt
;
-- END OF SILVER LAYER
------------------------------------------------------


-- This whole block is a bit broken
/*
create or replace procedure disable_dynamic_tables()
--- This procedure can be called to disable dynamic tables so that they only refresh when a task calls them
returns string
language sql
$$
begin
    alter dynamic table devices SET SCHEDULER = DISABLE;
    alter dynamic table device_lookup SET SCHEDULER = DISABLE;
    alter dynamic table events SET SCHEDULER = DISABLE;
    alter dynamic table geography SET SCHEDULER = DISABLE;
    alter dynamic table pages SET SCHEDULER = DISABLE;
    alter dynamic table session SET SCHEDULER = DISABLE;
    alter dynamic table users SET SCHEDULER = DISABLE;
    alter dynamic table user_properties SET SCHEDULER = DISABLE;
    return 'dynamic tables removed from schedule';
end;
$$
;

show dynamic tables;


create or replace procedure enable_dynamic_tables()
-- This procedure can be called to enable dynamic tables so that they only refresh relative to their target_lag
returns string
language sql
$$
begin
    alter dynamic table devices SET SCHEDULER = ENABLE target_lag = '1 day';
    alter dynamic table device_lookup SET SCHEDULER = ENABLE target_lag = '1 day';
    alter dynamic table events SET SCHEDULER = ENABLE target_lag = '1 day';
    alter dynamic table geography SET SCHEDULER = ENABLE target_lag = '1 day';
    alter dynamic table pages SET SCHEDULER = ENABLE target_lag = '1 day';
    alter dynamic table session SET SCHEDULER = ENABLE target_lag = '1 day';
    alter dynamic table users SET SCHEDULER = ENABLE target_lag = '1 day';
    alter dynamic table user_properties SET SCHEDULER = ENABLE target_lag = '1 day';
    return 'dynamic tables enabled';
end;
$$
;
*/
create or replace procedure suspend_dynamic_tables()
--- This procedure can be called to suspend dynamic tables, temporarily pausing automatic updates
returns string
language sql
as
$$
begin
    alter dynamic table devices suspend;
    alter dynamic table device_lookup suspend;
    alter dynamic table events suspend;
    alter dynamic table geography suspend;
    alter dynamic table pages suspend;
    alter dynamic table session suspend;
    alter dynamic table users suspend;
    alter dynamic table user_properties suspend;
    return 'dynamic tables suspended';
end;
$$
;

create or replace procedure resume_dynamic_tables()
--- This procedure can be called to suspend dynamic tables,  resuming automatic updates
returns string
language sql
as
$$
begin
    alter dynamic table devices resume;
    alter dynamic table device_lookup resume;
    alter dynamic table events resume;
    alter dynamic table geography resume;
    alter dynamic table pages resume;
    alter dynamic table session resume;
    alter dynamic table users resume;
    alter dynamic table user_properties resume;
    return 'dynamic tables resumed';
end;
$$
;


---------
---orchestrating updates of these DYNAMIC tables
create or replace procedure refresh_dynamic_tables()
returns string
language sql
as
$$
begin
    alter dynamic table devices refresh;
    alter dynamic table device_lookup refresh;
    alter dynamic table events refresh;
    alter dynamic table geography refresh;
    alter dynamic table pages refresh;
    alter dynamic table session refresh;
    alter dynamic table users refresh;
    alter dynamic table user_properties refresh;
    return 'Dynamic tables successfully refreshed';
end;
$$
;

create or replace task schedule_daily_dt_refresh
  warehouse = ANALYTICS_WH -- Replace with your Snowflake warehouse
  schedule = 'USING CRON 30 9 * * * Europe/London' -- Check this is a valid timezone!
as
  call refresh_daily_dynamic_tables();

alter task schedule_daily_dt_refresh resume;



---------------------------------------------------------------

-- GOLD LAYER TABLES




-- create tables based on event type

