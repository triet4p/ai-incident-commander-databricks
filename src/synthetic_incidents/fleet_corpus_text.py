"""Sentence and heading templates for fleet corpus bodies.

Templates carry ``str.format`` placeholders (``{service_id}``, ``{metric}``,
``{unit}``, ``{dependency}``, and friends) filled by the corpus builder.
Postmortem templates stay in the past tense: they record an earlier period
and never read as present-day instructions.
"""

from __future__ import annotations

from collections.abc import Mapping

OPERATIONS_SENTENCES: tuple[str, ...] = (
    "Record the service, metric name, canonical unit, window start, and source availability time before drawing any conclusion about {topic}.",
    "Keep absent telemetry visible as a gap in the notes instead of replacing a missing window with zero or with a value from another service.",
    "Compare {metric} samples only when they share the same unit ({unit}) and cover the same observation window.",
    "Review the {dependency} samples beside the {service_name} samples and state separately what each side showed.",
    "Preserve request and correlation identifiers when they are present so metric, log, and trace observations can be aligned without guessing.",
    "Deployment timing is context for the investigation; proximity in time alone does not establish that a release caused the observed signal.",
    "Note whether each reading was available at the diagnostic cutoff or arrived later, because the two facts answer different questions.",
    "Name the exact interval behind every average or peak mentioned in the notes, and keep {other_metric} readings out of a {metric} comparison.",
    "When {service_id} depends on {dependency}, check both sides of that edge before attributing a change to local behavior alone.",
    "Write down which signals were checked and found unchanged; a recorded negative check is evidence about the state of the service.",
    "Keep the {topic} review scoped to {service_name} and its direct dependencies, and list any wider look as a separate step.",
    "If a trace is only partly visible at the cutoff, record the coverage as partial rather than treating the visible spans as the whole request.",
)

DIAGNOSTIC_SENTENCES: tuple[str, ...] = (
    "Start the diagnostic pass by aligning {metric} readings on one clock and one window, then look for the first interval where the series diverge.",
    "Use the dependency edge between {service_id} and {dependency} to order the observations before comparing their values.",
    "Check whether a log carrying a trace identifier and a log carrying only a correlation identifier describe the same request path.",
    "A gap in the {metric} series is an observation about collection, not a reading of zero, and it stays in the report as a gap.",
    "Compare {other_metric} against {metric} only after confirming that both use the units recorded for them ({unit} applies to {metric}).",
    "When spans arrive late, separate the event time of the span from the time it became visible at the cutoff.",
    "Re-read the alert transitions for {service_name} beside the metric window; a firing alert and a resolved alert bound the interval under review.",
    "Record which dependencies were outside the window under review so a later reader does not mistake a scoped check for a fleet-wide one.",
    "If two symptoms share one window, note the coincidence and the evidence needed to separate them instead of merging them into one claim.",
    "Keep retry deliveries distinct from repeated signals: a replayed record with the same key and hash is one observation delivered twice.",
)

MITIGATION_SENTENCES: tuple[str, ...] = (
    "Prefer the smallest reversible step that addresses the observed {topic} signal, and record its start time and scope before applying it.",
    "Before changing traffic, retries, or timeouts on {service_name}, confirm the {metric} window and the {dependency} readings that motivate the change.",
    "After a mitigation, re-read the same {metric} window definition used before the change so the comparison stays honest.",
    "A rollback decision needs its own observation window; do not judge it by the samples that motivated the original change.",
    "Record the release version involved in any change near the incident window, without treating that timing as proof of cause.",
    "Keep the mitigation scoped to {service_id} unless the dependency evidence shows the same pattern on {dependency}.",
    "Note the availability time of every post-change sample used to judge the step, especially samples that arrived after the cutoff under review.",
    "If the signal does not move after the first step, stop and re-check the window and coverage before applying a second, wider change.",
    "Write the expected effect of the step in {metric} terms ({unit}) before applying it, so the follow-up reading can be compared against a stated expectation.",
    "Preserve the pre-change readings unchanged in the notes; later windows are added as new observations, not edits to the earlier record.",
)

POSTMORTEM_SENTENCES: tuple[str, ...] = (
    "At the time, reviewers recorded {metric} readings for {service_name} alongside the {dependency} observation and kept the two windows separate in the notes.",
    "The earlier review preserved the alert timing, the request references that were available then, and the follow-up checks agreed at that point.",
    "This historical record describes what was observed during the earlier {topic} period; it is not guidance for a present incident.",
    "The reviewers at the time noted which telemetry was missing from the {metric} series and left those intervals marked as gaps.",
    "Deployment activity near the earlier window was recorded as context, and the review did not treat that timing as proof of cause.",
    "Follow-up notes from the period show which {other_metric} checks were repeated after the first review pass and what they showed then.",
    "The retained evidence from that period covered {service_id} directly; wider fleet readings were not part of the earlier record.",
    "Lessons recorded at the end of the review were framed as questions for later operators, based on the evidence available during that period.",
    "Where a trace was only partly visible at the time, the review recorded the coverage limit instead of reconstructing the missing spans.",
    "The closing notes listed the observations that remained open when the earlier review ended, with their windows and units as recorded then.",
)

# Heading plans by slot, one entry per section position (H1 first).
HEADING_PLANS: Mapping[int, tuple[tuple[int, str], ...]] = {
    0: (
        (1, "{title}"),
        (2, "Purpose and scope"),
        (2, "Signals to review first"),
        (3, "Reading the observation window"),
        (2, "Checks by dependency"),
        (2, "Escalation notes"),
        (3, "Recording the handoff"),
        (2, "Appendix: review checklist"),
    ),
    1: (
        (1, "{title}"),
        (2, "Symptom patterns"),
        (2, "Correlating timestamps"),
        (3, "Coverage limits"),
        (2, "Metric comparisons"),
        (2, "Trace and log alignment"),
        (3, "Unresolved observations"),
        (2, "Appendix: diagnostic checklist"),
    ),
    2: (
        (1, "{title}"),
        (2, "Mitigation principles"),
        (2, "Before changing behavior"),
        (3, "Scoping the step"),
        (2, "Judging the effect"),
        (2, "Rollback considerations"),
        (3, "Recording the outcome"),
        (2, "Appendix: change checklist"),
    ),
    3: (
        (1, "{title}"),
        (2, "Summary of the earlier incident"),
        (2, "Timeline as recorded"),
        (3, "What was observed then"),
        (2, "Contributing conditions at the time"),
        (2, "Follow-up actions recorded"),
        (3, "Evidence retained"),
        (2, "Appendix: retained evidence"),
    ),
}

