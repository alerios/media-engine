//! The call-app client (jambonz-compatible protocol) and per-call state machine (in-process; see `service`).

pub mod actions;
pub mod app_socket;
pub mod routes;
pub mod service;
