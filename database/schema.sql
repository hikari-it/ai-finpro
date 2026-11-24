CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE TABLE cities (
 id BIGSERIAL PRIMARY KEY, code VARCHAR(40) UNIQUE NOT NULL, name VARCHAR(120) NOT NULL,
 province VARCHAR(120), latitude DOUBLE PRECISION NOT NULL, longitude DOUBLE PRECISION NOT NULL,
 timezone VARCHAR(40) NOT NULL DEFAULT 'Asia/Jakarta', is_active BOOLEAN NOT NULL DEFAULT TRUE,
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE data_sources (
 id BIGSERIAL PRIMARY KEY, code VARCHAR(60) UNIQUE NOT NULL, name VARCHAR(160) NOT NULL,
 provider VARCHAR(120), source_type VARCHAR(50) NOT NULL, base_url TEXT, notes TEXT,
 is_active BOOLEAN NOT NULL DEFAULT TRUE, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE air_quality_observations (
 id BIGSERIAL PRIMARY KEY, city_id BIGINT NOT NULL REFERENCES cities(id),
 source_id BIGINT REFERENCES data_sources(id), observed_at TIMESTAMPTZ NOT NULL,
 pm25 DOUBLE PRECISION, pm10 DOUBLE PRECISION, pm1 DOUBLE PRECISION, aqi DOUBLE PRECISION,
 temperature_c DOUBLE PRECISION, relative_humidity DOUBLE PRECISION, raw_payload JSONB,
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE(city_id,source_id,observed_at)
);
CREATE INDEX idx_air_obs_city_time ON air_quality_observations(city_id,observed_at DESC);
CREATE TABLE weather_observations (
 id BIGSERIAL PRIMARY KEY, city_id BIGINT NOT NULL REFERENCES cities(id),
 source_id BIGINT REFERENCES data_sources(id), observed_at TIMESTAMPTZ NOT NULL,
 temperature_c DOUBLE PRECISION, relative_humidity DOUBLE PRECISION, wind_speed_ms DOUBLE PRECISION,
 wind_direction_deg DOUBLE PRECISION, precipitation_mm DOUBLE PRECISION, pressure_hpa DOUBLE PRECISION,
 boundary_layer_height_m DOUBLE PRECISION, raw_payload JSONB,
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE(city_id,source_id,observed_at)
);
CREATE TABLE fire_hotspots (
 id BIGSERIAL PRIMARY KEY, source_id BIGINT REFERENCES data_sources(id), external_id VARCHAR(120),
 detected_at TIMESTAMPTZ NOT NULL, latitude DOUBLE PRECISION NOT NULL, longitude DOUBLE PRECISION NOT NULL,
 confidence VARCHAR(30), brightness DOUBLE PRECISION, frp_mw DOUBLE PRECISION, satellite VARCHAR(40),
 raw_payload JSONB, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE(source_id,external_id)
);
CREATE TABLE model_versions (
 id BIGSERIAL PRIMARY KEY, model_name VARCHAR(120) NOT NULL, version VARCHAR(80) NOT NULL,
 framework VARCHAR(80), artifact_uri TEXT, feature_set JSONB, training_started_at TIMESTAMPTZ,
 training_finished_at TIMESTAMPTZ, training_data_start TIMESTAMPTZ, training_data_end TIMESTAMPTZ,
 metrics JSONB, is_active BOOLEAN NOT NULL DEFAULT FALSE, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 UNIQUE(model_name,version)
);
CREATE TABLE prediction_runs (
 id UUID PRIMARY KEY DEFAULT gen_random_uuid(), model_version_id BIGINT REFERENCES model_versions(id),
 run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), input_data_cutoff TIMESTAMPTZ,
 status VARCHAR(30) NOT NULL DEFAULT 'completed', notes TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE predictions (
 id BIGSERIAL PRIMARY KEY, run_id UUID NOT NULL REFERENCES prediction_runs(id) ON DELETE CASCADE,
 city_id BIGINT NOT NULL REFERENCES cities(id), generated_at TIMESTAMPTZ NOT NULL,
 target_at TIMESTAMPTZ NOT NULL, horizon_hours SMALLINT NOT NULL CHECK(horizon_hours IN(1,3,6,12,24,48,72)),
 pm25_predicted DOUBLE PRECISION NOT NULL CHECK(pm25_predicted>=0),
 lower_bound DOUBLE PRECISION, upper_bound DOUBLE PRECISION, predicted_ispu INTEGER,
 predicted_category VARCHAR(40), explanation JSONB, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 UNIQUE(run_id,city_id,horizon_hours)
);
CREATE INDEX idx_predictions_city_target ON predictions(city_id,target_at DESC);
CREATE TABLE prediction_evaluations (
 id BIGSERIAL PRIMARY KEY, prediction_id BIGINT NOT NULL REFERENCES predictions(id),
 observation_id BIGINT NOT NULL REFERENCES air_quality_observations(id),
 evaluated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), absolute_error DOUBLE PRECISION,
 squared_error DOUBLE PRECISION, percentage_error DOUBLE PRECISION,
 UNIQUE(prediction_id,observation_id)
);
CREATE TABLE alerts (
 id BIGSERIAL PRIMARY KEY, city_id BIGINT NOT NULL REFERENCES cities(id),
 prediction_id BIGINT REFERENCES predictions(id), alert_type VARCHAR(40) NOT NULL,
 severity VARCHAR(30) NOT NULL, title VARCHAR(180) NOT NULL, message TEXT NOT NULL,
 valid_from TIMESTAMPTZ NOT NULL, valid_until TIMESTAMPTZ,
 status VARCHAR(30) NOT NULL DEFAULT 'active', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE interaction_logs (
 id BIGSERIAL PRIMARY KEY, city_id BIGINT REFERENCES cities(id),
 interaction_type VARCHAR(40) NOT NULL, user_message TEXT, assistant_message TEXT,
 context JSONB, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO cities(code,name,province,latitude,longitude,timezone) VALUES
('pekanbaru','Pekanbaru','Riau',0.5071,101.4478,'Asia/Jakarta'),
('pontianak','Pontianak','Kalimantan Barat',-0.0263,109.3425,'Asia/Jakarta'),
('palangkaraya','Palangkaraya','Kalimantan Tengah',-2.2096,113.9213,'Asia/Jakarta'),
('jakarta','Jakarta','DKI Jakarta',-6.2088,106.8456,'Asia/Jakarta'),
('bandung','Bandung','Jawa Barat',-6.9175,107.6191,'Asia/Jakarta'),
('semarang','Semarang','Jawa Tengah',-6.9667,110.4167,'Asia/Jakarta'),
('malang','Malang','Jawa Timur',-7.9666,112.6326,'Asia/Jakarta'),
('denpasar','Denpasar','Bali',-8.6705,115.2126,'Asia/Makassar'),
('makassar','Makassar','Sulawesi Selatan',-5.1477,119.4327,'Asia/Makassar'),
('jayapura','Jayapura','Papua',-2.5337,140.7181,'Asia/Jayapura')
ON CONFLICT(code) DO NOTHING;
INSERT INTO data_sources(code,name,provider,source_type,base_url,notes) VALUES
('open_meteo_air','Open-Meteo Air Quality','Open-Meteo','modeled_api','https://air-quality-api.open-meteo.com/','CAMS-based modeled estimates, not ground measurements.'),
('open_meteo_weather','Open-Meteo Weather','Open-Meteo','weather_api','https://api.open-meteo.com/','Retain product and timestamp provenance.'),
('openaq','OpenAQ','OpenAQ','ground_station_api','https://api.openaq.org/','Ground station data; coverage varies.'),
('nasa_firms','NASA FIRMS','NASA','satellite_hotspot_api','https://firms.modaps.eosdis.nasa.gov/','Hotspot detections, not direct PM2.5 readings.'),
('bmkg','BMKG Open Data','BMKG','official_api','https://api.bmkg.go.id/','Store the exact product and source timestamp.')
ON CONFLICT(code) DO NOTHING;
