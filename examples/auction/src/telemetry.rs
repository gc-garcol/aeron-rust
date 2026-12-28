//! Traces, metrics and logs over OTLP/HTTP, for both programs.
//!
//! They are exported when `OTEL_EXPORTER_OTLP_ENDPOINT` is set, e.g. `http://localhost:20493`.
//! Without it only the console log remains and the instruments do nothing. The other standard
//! variables apply too, e.g. `OTEL_TRACES_SAMPLER`.

use std::io::IsTerminal;
use std::sync::LazyLock;
use std::time::Duration;

use opentelemetry::metrics::{Histogram, Meter};
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider,
};
use opentelemetry::{global, Context, InstrumentationScope, KeyValue};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, MetricExporter, SpanExporter};
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

use crate::protocol::TraceContext;

const METRIC_INTERVAL: Duration = Duration::from_secs(5);
const SCOPE: &str = "auction";
/// Seconds: a command usually takes about a millisecond.
pub const REQUEST_BUCKETS: &[f64] = &[
    0.000_05, 0.000_1, 0.000_25, 0.000_5, 0.001, 0.002, 0.003, 0.005, 0.0075, 0.01, 0.025, 0.05,
    0.1, 0.5, 1.0, 5.0,
];

/// Sends what is left when dropped.
#[derive(Debug, Default)]
pub struct Telemetry {
    traces: Option<SdkTracerProvider>,
    metrics: Option<SdkMeterProvider>,
    logs: Option<SdkLoggerProvider>,
}

/// Call once, outside of an async runtime.
pub fn init(service: &'static str, instance: &str) -> Result<Telemetry, String> {
    let filter = || EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let console = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .with_target(false)
        .with_filter(filter());
    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").unwrap_or_default();
    if endpoint.is_empty() {
        tracing_subscriber::registry().with(console).init();
        return Ok(Telemetry::default());
    }

    let resource = Resource::builder()
        .with_service_name(service)
        .with_attribute(KeyValue::new("service.namespace", "auction"))
        .with_attribute(KeyValue::new("service.instance.id", instance.to_string()))
        .build();
    let failed = |e: opentelemetry_otlp::ExporterBuildError| format!("OTLP to {endpoint}: {e}");
    let traces = SdkTracerProvider::builder()
        .with_batch_exporter(
            SpanExporter::builder()
                .with_http()
                .build()
                .map_err(failed)?,
        )
        .with_resource(resource.clone())
        .build();
    let exporter = MetricExporter::builder()
        .with_http()
        .build()
        .map_err(failed)?;
    let metrics = SdkMeterProvider::builder()
        .with_reader(
            PeriodicReader::builder(exporter)
                .with_interval(METRIC_INTERVAL)
                .build(),
        )
        .with_resource(resource.clone())
        .build();
    let logs = SdkLoggerProvider::builder()
        .with_batch_exporter(LogExporter::builder().with_http().build().map_err(failed)?)
        .with_resource(resource)
        .build();
    global::set_tracer_provider(traces.clone());
    global::set_meter_provider(metrics.clone());
    // Only this example's own logs: those of the exporter would feed on themselves.
    let own = EnvFilter::new("off,auction_example=info,auction_node=info,auction_gateway=info");
    tracing_subscriber::registry()
        .with(console)
        .with(OpenTelemetryTracingBridge::new(&logs).with_filter(own))
        .init();
    Ok(Telemetry {
        traces: Some(traces),
        metrics: Some(metrics),
        logs: Some(logs),
    })
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        if let Some(t) = &self.traces {
            let _ = t.shutdown();
        }
        if let Some(m) = &self.metrics {
            let _ = m.shutdown();
        }
        if let Some(l) = &self.logs {
            let _ = l.shutdown();
        }
    }
}

pub fn tracer() -> global::BoxedTracer {
    global::tracer_provider().tracer_with_scope(InstrumentationScope::builder(SCOPE).build())
}

/// Seconds: applying a command takes a few microseconds.
pub const APPLY_BUCKETS: &[f64] = &[
    1e-6, 2e-6, 3e-6, 5e-6, 7.5e-6, 1e-5, 2e-5, 5e-5, 1e-4, 1e-3, 1e-2,
];

pub fn meter() -> Meter {
    global::meter(SCOPE)
}

pub fn latency(name: &'static str, description: &'static str, buckets: &[f64]) -> Histogram<f64> {
    meter()
        .f64_histogram(name)
        .with_unit("s")
        .with_description(description)
        .with_boundaries(buckets.to_vec())
        .build()
}

/// The span of `cx` as it travels in a [`Request`](crate::protocol::Request).
pub fn to_wire(cx: &Context) -> TraceContext {
    let span = cx.span();
    let span = span.span_context();
    if !span.is_valid() {
        return TraceContext::default();
    }
    TraceContext {
        trace_id: span.trace_id().to_bytes(),
        span_id: span.span_id().to_bytes(),
        flags: span.trace_flags().to_u8(),
    }
}

/// The context of a caller elsewhere; empty for a request without a trace.
pub fn from_wire(t: &TraceContext) -> Context {
    Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_bytes(t.trace_id),
        SpanId::from_bytes(t.span_id),
        TraceFlags::new(t.flags),
        true,
        TraceState::NONE,
    ))
}

/// The caller's context from HTTP headers (`traceparent`).
pub fn from_headers(headers: &axum::http::HeaderMap) -> Context {
    struct Headers<'a>(&'a axum::http::HeaderMap);
    impl opentelemetry::propagation::Extractor for Headers<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key)?.to_str().ok()
        }
        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(|k| k.as_str()).collect()
        }
    }
    static PROPAGATOR: LazyLock<TraceContextPropagator> =
        LazyLock::new(TraceContextPropagator::new);
    PROPAGATOR.extract_with_context(&Context::new(), &Headers(headers))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trace_context_survives_the_cluster() {
        let mut headers = axum::http::HeaderMap::new();
        let parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        headers.insert("traceparent", parent.parse().unwrap());
        let wire = to_wire(&from_headers(&headers));
        assert_eq!(wire.flags, 1);
        let there = from_wire(&wire);
        assert_eq!(
            there.span().span_context().trace_id().to_string(),
            "0af7651916cd43dd8448eb211c80319c"
        );
        assert_eq!(to_wire(&there), wire);
        assert_eq!(to_wire(&Context::new()), TraceContext::default());
        assert!(!from_wire(&TraceContext::default())
            .span()
            .span_context()
            .is_valid());
    }
}
