//! Axum integration for Datastar.

use {
    crate::{
        consts::{self, DATASTAR_REQ_HEADER_STR},
        prelude::{DatastarEvent, ExecuteScript, PatchElements, PatchSignals},
    },
    axum::{
        Json,
        body::Bytes,
        extract::{FromRequest, OptionalFromRequest, Query, Request},
        http::{self, HeaderValue, header::CONTENT_TYPE},
        response::{IntoResponse, Response, sse::Event},
    },
    serde::{Deserialize, de::DeserializeOwned},
    std::fmt::Write,
};

impl PatchElements {
    /// Write this [`PatchElements`] into an Axum SSE [`Event`].
    pub fn write_as_axum_sse_event(&self) -> Event {
        self.as_datastar_event().write_as_axum_sse_event()
    }
}

impl From<PatchElements> for Event {
    fn from(value: PatchElements) -> Self {
        value.write_as_axum_sse_event()
    }
}

impl From<&PatchElements> for Event {
    fn from(value: &PatchElements) -> Self {
        value.write_as_axum_sse_event()
    }
}

impl PatchSignals {
    /// Write this [`PatchSignals`] into an Axum SSE [`Event`].
    pub fn write_as_axum_sse_event(&self) -> Event {
        self.as_datastar_event().write_as_axum_sse_event()
    }
}

impl From<PatchSignals> for Event {
    fn from(value: PatchSignals) -> Self {
        value.write_as_axum_sse_event()
    }
}

impl From<&PatchSignals> for Event {
    fn from(value: &PatchSignals) -> Self {
        value.write_as_axum_sse_event()
    }
}

impl ExecuteScript {
    /// Write this [`ExecuteScript`] into an Axum SSE [`Event`].
    pub fn write_as_axum_sse_event(&self) -> Event {
        self.as_datastar_event().write_as_axum_sse_event()
    }
}

impl From<ExecuteScript> for Event {
    fn from(value: ExecuteScript) -> Self {
        value.write_as_axum_sse_event()
    }
}

impl From<&ExecuteScript> for Event {
    fn from(value: &ExecuteScript) -> Self {
        value.write_as_axum_sse_event()
    }
}

impl DatastarEvent {
    /// Turn this [`DatastarEvent`] into an Axum SSE [`Event`].
    pub fn write_as_axum_sse_event(&self) -> Event {
        let event = Event::default().event(self.event.as_str());

        let event = if self.retry.as_millis() != (consts::DEFAULT_SSE_RETRY_DURATION as u128) {
            event.retry(self.retry)
        } else {
            event
        };

        let event = match self.id.as_deref() {
            Some(id) => event.id(id),
            None => event,
        };

        let mut data = String::with_capacity(
            (self.data.iter().map(|s| s.len()).sum::<usize>() + self.data.len()).saturating_sub(1),
        );

        let mut sep = "";
        for line in self.data.iter() {
            // Assumption: std::fmt::write does not fail ever for [`String`].
            let _ = write!(&mut data, "{sep}{line}");
            sep = "\n";
        }

        event.data(data)
    }
}

impl From<DatastarEvent> for Event {
    fn from(value: DatastarEvent) -> Self {
        value.write_as_axum_sse_event()
    }
}

impl From<&DatastarEvent> for Event {
    fn from(value: &DatastarEvent) -> Self {
        value.write_as_axum_sse_event()
    }
}

#[derive(Deserialize)]
struct DatastarParam {
    datastar: serde_json::Value,
}

/// [`ReadSignals`] is a request extractor that reads datastar signals from the request.
///
/// # Examples
///
/// ```
/// use datastar::axum::ReadSignals;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Signals {
///     foo: String,
///     bar: i32,
/// }
///
/// async fn handler(ReadSignals(signals): ReadSignals<Signals>) {
///    println!("foo: {}", signals.foo);
///    println!("bar: {}", signals.bar);
/// }
///
/// ```
#[derive(Debug)]
pub struct ReadSignals<T: DeserializeOwned>(pub T);

impl<T: DeserializeOwned, S: Send + Sync> OptionalFromRequest<S> for ReadSignals<T>
where
    Bytes: FromRequest<S>,
{
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Option<Self>, Self::Rejection> {
        if req.headers().get(DATASTAR_REQ_HEADER_STR).is_none() {
            return Ok(None);
        }
        Ok(Some(
            <Self as FromRequest<S>>::from_request(req, state).await?,
        ))
    }
}

impl<T: DeserializeOwned, S: Send + Sync> FromRequest<S> for ReadSignals<T>
where
    Bytes: FromRequest<S>,
{
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let signals = read_signals_from_request(req, state).await?;
        Ok(Self(signals))
    }
}

/// [`ReadSignalsOrPayload`]
///
#[derive(Debug)]
pub enum ReadSignalsOrPayload<T, F> {
    /// [`ReadSignalsOrPayload::Signals`]
    ///
    Signals(T),
    /// [`ReadSignalsOrPayload::ReactivePayload`]
    ///
    ReactivePayload(F),
    /// [`ReadSignalsOrPayload::Payload`]
    ///
    Payload(F),
}

impl<T, F> ReadSignalsOrPayload<T, F> {
    /// Indicate if this was extracted from a reactive datastar request or not.
    pub fn is_reatcive(&self) -> bool {
        matches!(
            self,
            ReadSignalsOrPayload::Signals(_) | ReadSignalsOrPayload::ReactivePayload(_)
        )
    }
}

impl<T, F, R, S> FromRequest<S> for ReadSignalsOrPayload<T, F>
where
    T: DeserializeOwned,
    F: FromRequest<S, Rejection = R>,
    R: IntoResponse,
    S: Send + Sync,
    Bytes: FromRequest<S>,
{
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        const FORM_CONTENT_TYPE: HeaderValue =
            HeaderValue::from_static("application/x-www-form-urlencoded");

        if req.headers().get(DATASTAR_REQ_HEADER_STR).is_none() {
            let payload = F::from_request(req, state)
                .await
                .map_err(|err| err.into_response())?;
            Ok(Self::Payload(payload))
        } else if req.headers().get(CONTENT_TYPE) == Some(&FORM_CONTENT_TYPE) {
            let payload = F::from_request(req, state)
                .await
                .map_err(|err| err.into_response())?;
            Ok(Self::ReactivePayload(payload))
        } else {
            let signals = read_signals_from_request(req, state).await?;
            Ok(Self::Signals(signals))
        }
    }
}

async fn read_signals_from_request<T: DeserializeOwned, S: Send + Sync>(
    req: Request,
    state: &S,
) -> Result<T, Response> {
    match *req.method() {
        http::Method::GET => {
            let query = Query::<DatastarParam>::from_request(req, state)
                .await
                .map_err(IntoResponse::into_response)?;

            let signals = query.0.datastar.as_str().ok_or(
                (http::StatusCode::BAD_REQUEST, "Failed to parse JSON str").into_response(),
            )?;

            serde_json::from_str(signals).map_err(
                #[cfg_attr(not(feature = "tracing"), expect(unused_variables))]
                |err| {
                    #[cfg(feature = "tracing")]
                    tracing::debug!(%err, "failed to parse JSON value");

                    (
                        http::StatusCode::BAD_REQUEST,
                        "Failed to parse JSON value from query",
                    )
                        .into_response()
                },
            )
        }
        _ => {
            let Json(json) = <Json<T> as FromRequest<S>>::from_request(req, state)
                .await
                .map_err(
                    #[cfg_attr(not(feature = "tracing"), expect(unused_variables))]
                    |err| {
                        #[cfg(feature = "tracing")]
                        tracing::debug!(%err, "failed to parse JSON value from payload");

                        (
                            http::StatusCode::BAD_REQUEST,
                            "Failed to parse JSON value from payload",
                        )
                            .into_response()
                    },
                )?;
            Ok(json)
        }
    }
}

/// Datastar's headers
pub mod header {
    use {
        crate::consts::ElementPatchMode,
        axum::http::{HeaderName, HeaderValue},
    };

    /// A CSS selector for the target elements to patch
    pub const DATASTAR_SELECTOR: HeaderName = HeaderName::from_static("datastar-selector");

    /// How to patch the elements (See [`ElementPatchMode`]). Defaults to [`ElementPatchMode::Outer`].
    pub const DATASTAR_MODE: HeaderName = HeaderName::from_static("datastar-mode");

    /// Whether to use the [View Transition API](https://developer.mozilla.org/en-US/docs/Web/API/View_Transition_API) when patching elements.
    pub const DATASTAR_USE_VIEW_TRANSITION: HeaderName =
        HeaderName::from_static("datastar-use-view-transition");

    /// If set to true, only patch signals that don’t already exist
    pub const DATASTAR_ONLY_IF_MISSING: HeaderName =
        HeaderName::from_static("datastar-only-if-missing");

    /// Sets the script element’s attributes using a JSON encoded string.
    pub const DATASTAR_SCRIPT_ATTRIBUTES: HeaderName =
        HeaderName::from_static("datastar-script-attributes");

    impl From<ElementPatchMode> for HeaderValue {
        fn from(value: ElementPatchMode) -> Self {
            HeaderValue::from_static(value.as_str())
        }
    }
}
