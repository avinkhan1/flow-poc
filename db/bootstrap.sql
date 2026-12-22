-- Local development only. In a deployed environment the logins are created by
-- infrastructure code and their passwords live in a secret store.

CREATE ROLE flow_owner LOGIN PASSWORD 'owner_dev';
CREATE ROLE services NOLOGIN;
CREATE ROLE flow_app LOGIN PASSWORD 'app_dev' IN ROLE services;
CREATE ROLE flow_dispatcher LOGIN PASSWORD 'dispatcher_dev';

CREATE DATABASE flow OWNER flow_owner;
CREATE DATABASE flow_test OWNER flow_owner;
