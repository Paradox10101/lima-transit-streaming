CREATE CATALOG IF NOT EXISTS lima_transit COMMENT 'Lima en tiempo real: posiciones de buses en streaming';
CREATE SCHEMA IF NOT EXISTS lima_transit.bronze;
CREATE SCHEMA IF NOT EXISTS lima_transit.silver;
CREATE SCHEMA IF NOT EXISTS lima_transit.gold;
