import functools
import itertools
from datetime import UTC, datetime, timedelta
from logging import Logger
from typing import AsyncGenerator, Iterable, NamedTuple

from estuary_cdk.capture import Task
from estuary_cdk.capture.common import (
    Resource,
    SnapshotResource,
    open_binding,
    ReductionStrategy,
    ResourceConfig,
)
from estuary_cdk.flow import CaptureBinding
from estuary_cdk.http import HTTPError, HTTPMixin, HTTPSession, TokenSource

from .api import (
    DELAYED_LAG,
    FORM_SUBMISSIONS_LAG,
    FetchDelayedFn,
    FetchRecentFn,
    FormIdCache,
    backfill_conversation_messages,
    backfill_conversation_threads,
    check_campaigns_access,
    check_conversations_access,
    fetch_conversation_messages,
    fetch_conversation_threads,
    snapshot_conversation_channel_accounts,
    snapshot_conversation_channels,
    snapshot_conversation_inboxes,
    fetch_campaigns,
    fetch_campaigns_page,
    fetch_contact_list_memberships,
    fetch_contact_lists_page,
    check_contact_list_memberships_access,
    check_contact_lists_access,
    check_line_items_access,
    check_products_access,
    check_tickets_access,
    dt_to_ms,
    probe_associations,
    is_missing_scope_error,
    fetch_contact_list_memberships_page,
    fetch_contact_lists,
    fetch_deal_pipelines,
    fetch_delayed_changes,
    fetch_delayed_companies,
    fetch_delayed_contacts,
    fetch_delayed_custom_objects,
    fetch_delayed_deals,
    fetch_delayed_email_events,
    fetch_delayed_engagements,
    fetch_delayed_feedback_submissions,
    fetch_delayed_goals,
    fetch_delayed_leads,
    fetch_delayed_line_items,
    fetch_delayed_marketing_emails,
    fetch_delayed_orders,
    fetch_delayed_products,
    fetch_delayed_tickets,
    fetch_delayed_workflows,
    fetch_email_events_page,
    fetch_form_submissions,
    fetch_form_submissions_page,
    fetch_forms,
    fetch_marketing_emails_page,
    fetch_marketing_event_participants,
    fetch_marketing_events,
    fetch_owners,
    fetch_page_with_associations,
    fetch_properties,
    fetch_realtime_changes,
    fetch_recent_companies,
    fetch_recent_contacts,
    fetch_recent_custom_objects,
    fetch_recent_deals,
    fetch_recent_email_events,
    fetch_recent_engagements,
    fetch_recent_feedback_submissions,
    fetch_recent_goals,
    fetch_recent_leads,
    fetch_recent_line_items,
    fetch_recent_marketing_emails,
    fetch_recent_orders,
    fetch_recent_products,
    fetch_recent_tickets,
    fetch_recent_workflows,
    fetch_workflows_page,
    list_custom_objects,
)
from .models import (
    OAUTH2_SPEC,
    BaseCRMObject,
    Campaign,
    Company,
    Contact,
    CRMObject,
    ContactList,
    ContactListMembership,
    ConversationChannel,
    ConversationChannelAccount,
    ConversationInbox,
    ConversationMessage,
    ConversationThread,
    CustomObject,
    Deal,
    DealPipeline,
    EmailEvent,
    EndpointConfig,
    Engagement,
    FeedbackSubmission,
    Form,
    FormSubmission,
    Goals,
    Lead,
    LineItem,
    MarketingEmail,
    MarketingEvent,
    MarketingEventParticipant,
    Names,
    Order,
    Owner,
    Product,
    Property,
    HubspotResourceConfigWithSchedule,
    ResourceState,
    Ticket,
    Workflow,
    ConnectorState,
)


# Subtask identifiers for incremental capture.
REALTIME = "realtime"
DELAYED = "delayed"


class StandardCRMObject(NamedTuple):
    cls: type[BaseCRMObject]
    name: str
    fetch_recent: FetchRecentFn
    fetch_delayed: FetchDelayedFn


STANDARD_CRM_OBJECTS: list[StandardCRMObject] = [
    StandardCRMObject(Company, Names.companies, fetch_recent_companies, fetch_delayed_companies),
    StandardCRMObject(Contact, Names.contacts, fetch_recent_contacts, fetch_delayed_contacts),
    StandardCRMObject(Deal, Names.deals, fetch_recent_deals, fetch_delayed_deals),
    StandardCRMObject(Engagement, Names.engagements, fetch_recent_engagements, fetch_delayed_engagements),
    StandardCRMObject(Ticket, Names.tickets, fetch_recent_tickets, fetch_delayed_tickets),
    StandardCRMObject(Product, Names.products, fetch_recent_products, fetch_delayed_products),
    StandardCRMObject(LineItem, Names.line_items, fetch_recent_line_items, fetch_delayed_line_items),
    StandardCRMObject(Goals, Names.goals, fetch_recent_goals, fetch_delayed_goals),
    StandardCRMObject(Lead, Names.leads, fetch_recent_leads, fetch_delayed_leads),
    StandardCRMObject(
        FeedbackSubmission,
        Names.feedback_submissions,
        fetch_recent_feedback_submissions,
        fetch_delayed_feedback_submissions,
    ),
    StandardCRMObject(Order, Names.orders, fetch_recent_orders, fetch_delayed_orders),
]


async def _can_access_endpoint(
    log: Logger,
    gen: AsyncGenerator,
) -> bool:
    try:
        async for _ in gen:
            break

        return True
    except HTTPError as err:
        if is_missing_scope_error(log, err):
            return False
        else:
            raise


async def _remove_permission_blocked_resources(
    log: Logger, http: HTTPMixin, resources: list[Resource]
) -> list[Resource]:
    # Attempt to access resources' endpoints. If a resource's endpoint is
    # inaccessible, remove that resource from the list of discovered resources.
    PERMISSION_BLOCKED_RESOURCES: list[tuple[Names, AsyncGenerator]] = [
        (
            Names.marketing_emails,
            fetch_recent_marketing_emails(log, http, False, datetime.now(tz=UTC), None),
        ),
        (
            Names.email_events,
            fetch_recent_email_events(log, http, False, datetime.now(tz=UTC), None),
        ),
        (Names.forms, fetch_forms(http, log)),
        (Names.marketing_events, fetch_marketing_events(http, log)),
        (
            Names.marketing_event_participants,
            fetch_marketing_event_participants(http, log),
        ),
        (Names.form_submissions, fetch_form_submissions(http, log, 0)),
        (
            Names.feedback_submissions,
            fetch_recent_feedback_submissions(
                log, http, False, datetime.now(tz=UTC), None
            ),
        ),
        (
            Names.contact_lists,
            check_contact_lists_access(http, log),
        ),
        (
            Names.contact_list_memberships,
            check_contact_list_memberships_access(http, log),
        ),
        (
            Names.goals,
            fetch_recent_goals(
                log, http, False, datetime.now(tz=UTC), None,
            ),
        ),
        (
            Names.leads,
            fetch_recent_leads(
                log, http, False, datetime.now(tz=UTC), None,
            ),
        ),
        (
            Names.workflows,
            fetch_recent_workflows(
                log, http, False, datetime.now(tz=UTC), None,
            )
        ),
        (
            Names.orders,
            fetch_recent_orders(
                log,
                http,
                False,
                datetime.now(tz=UTC),
                None,
            ),
        ),
        (
            Names.campaigns,
            check_campaigns_access(http, log),
        ),
        (
            Names.tickets,
            check_tickets_access(http, log),
        ),
        (
            Names.products,
            check_products_access(http, log),
        ),
        (
            Names.line_items,
            check_line_items_access(http, log),
        ),
        *(
            (name, check_conversations_access(http, log))
            for name in (
                Names.conversation_threads,
                Names.conversation_messages,
                Names.conversation_inboxes,
                Names.conversation_channels,
                Names.conversation_channel_accounts,
            )
        ),
    ]

    for resource, gen in PERMISSION_BLOCKED_RESOURCES:
        if not await _can_access_endpoint(log, gen):
            resources = [r for r in resources if r.name != resource.name]

    return resources


def _resolve_custom_object_resource_name(
    name: str,
    useLegacyNaming: bool,
) -> str:
    return name if useLegacyNaming else f"custom_{name}"


async def _migrate_to_subtask_state(
    state: ResourceState,
    binding: CaptureBinding,
    task: Task,
    cursor: datetime,
) -> None:
    """
    Migrate from single-cursor state to REALTIME and DELAYED subtask state format.

    JSON Merge Patch (RFC 7396) interprets null values as "delete this key".
    By including "cursor": None in the dict, we remove the old cursor field
    while adding the new realtime/delayed subtasks in a single checkpoint.
    """
    migrated_inc_state: dict[str, ResourceState.Incremental | None] = {
        "cursor": None,  # Remove old cursor key via merge-patch
        REALTIME: ResourceState.Incremental(cursor=cursor),
        DELAYED: ResourceState.Incremental(cursor=cursor - DELAYED_LAG),
    }
    state.inc = migrated_inc_state

    task.log.info("Migrated incremental state.", {
        "migrated_inc_state": migrated_inc_state,
    })
    await task.checkpoint(
        ConnectorState(bindingStateV1={binding.stateKey: ResourceState(inc=migrated_inc_state)}),
    )


async def all_resources(
    log: Logger,
    http: HTTPMixin,
    config: EndpointConfig,
    should_check_permissions: bool = False,
) -> list[Resource]:
    http.token_source = TokenSource(
        oauth_spec=OAUTH2_SPEC, credentials=config.credentials
    )

    custom_object_names = await list_custom_objects(log, http)
    # Some HubSpot endpoints like /v3/properties/{objectType} do not work for every custom object type.
    # However, these endpoints do work if we prepend a "p_" to the beginning of the custom object name
    # and use that in the path instead.
    # Docs reference: https://developers.hubspot.com/docs/api/crm/crm-custom-objects#retrieve-existing-custom-objects
    custom_object_path_components = [f"p_{n}" for n in custom_object_names]

    with_history = config.capturePropertyHistory

    custom_object_resources = [
        crm_object_with_associations(
            CustomObject,
            _resolve_custom_object_resource_name(n, config.useLegacyNamingForCustomObjects),
            custom_object_path_components[index],
            http,
            with_history,
            functools.partial(
                fetch_recent_custom_objects, custom_object_path_components[index]
            ),
            functools.partial(
                fetch_delayed_custom_objects, custom_object_path_components[index]
            ),
        )
        for index, n in enumerate(custom_object_names)
    ]

    standard_object_resources = [
        *(
            crm_object_with_associations(
                obj.cls,
                obj.name,
                obj.name,
                http,
                with_history,
                obj.fetch_recent,
                obj.fetch_delayed,
            )
            for obj in STANDARD_CRM_OBJECTS
        ),
        properties(
            http,
            itertools.chain(
                (obj.name for obj in STANDARD_CRM_OBJECTS),
                custom_object_path_components,
            ),
        ),
        deal_pipelines(http),
        owners(http),
        email_events(http),
        forms(http),
        form_submissions(http),
        marketing_emails(http),
        marketing_events(http),
        marketing_event_participants(http),
        contact_lists(http),
        contact_list_memberships(http),
        workflows(http),
        campaigns(http),
        conversation_threads(http),
        conversation_messages(http),
        conversation_inboxes(http),
        conversation_channels(http),
        conversation_channel_accounts(http),
    ]

    if should_check_permissions:
        standard_object_resources = await _remove_permission_blocked_resources(log, http, standard_object_resources)


    # Resource names must be unique in the list of returned resources, but it's possible for a custom object
    # and a standard object to use the same resource name if the useLegacyNamingForCustomObjects flag is set.
    # If that happens, omit the standard object resource from the returned resource list.
    for custom_object_resource in custom_object_resources:
        standard_object_resources = [r for r in standard_object_resources if r.name != custom_object_resource.name]

    return [
        *custom_object_resources,
        *standard_object_resources,
    ]


def crm_object_with_associations(
    cls: type[CRMObject],
    object_name: str,
    path_component: str,
    http: HTTPSession,
    with_history: bool,
    fetch_recent: FetchRecentFn,
    fetch_delayed: FetchDelayedFn,
) -> Resource:

    async def open(
        binding: CaptureBinding[HubspotResourceConfigWithSchedule],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        # Warm the probe here so its cost and its log land at open rather than
        # midway through a page.
        await probe_associations(task.log, cls, http, path_component)

        # Emit a sourced schema to increase the inferred schema's complexity limit.
        properties = await fetch_properties(task.log, http, path_component)
        task.sourced_schema(binding_index, cls.sourced_schema(properties.results))
        await task.checkpoint(state=ConnectorState())

        # Migrate from single-cursor state to REALTIME and DELAYED subtask state.
        if isinstance(state.inc, ResourceState.Incremental) and isinstance(state.inc.cursor, datetime):
            await _migrate_to_subtask_state(state, binding, task, state.inc.cursor)

        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes={
                REALTIME: functools.partial(
                    fetch_realtime_changes,
                    path_component,
                    fetch_recent,
                    http,
                    with_history,
                ),
                DELAYED: functools.partial(
                    fetch_delayed_changes,
                    path_component,
                    fetch_delayed,
                    http,
                    with_history,
                ),
            },
            fetch_page=functools.partial(
                fetch_page_with_associations, cls, http, with_history, path_component
            ),
        )

    cutoff = datetime.now(tz=UTC)

    return Resource(
        name=object_name,
        key=["/id"],
        model=cls,
        open=open,
        initial_state=ResourceState(
            inc={
                REALTIME: ResourceState.Incremental(cursor=cutoff),
                DELAYED: ResourceState.Incremental(cursor=cutoff - DELAYED_LAG),
            },
            backfill=ResourceState.Backfill(next_page=None, cutoff=cutoff),
        ),
        # Default to performing a calculated properties refresh at 23:55 UTC every day for enabled CRM object bindings.
        initial_config=HubspotResourceConfigWithSchedule(name=object_name, schedule="55 23 * * *"),
        schema_inference=True,
        reduction_strategy=ReductionStrategy.MERGE,
    )


def properties(http: HTTPSession, object_names: Iterable[str]) -> Resource:

    async def snapshot(log: Logger) -> AsyncGenerator[Property, None]:
        for obj in object_names:
            try:
                properties = await fetch_properties(log, http, obj)
            except HTTPError as err:
                # This snapshot covers every object type at once, so an object the
                # token can't read must not take down the other objects' properties.
                if not is_missing_scope_error(log, err):
                    raise

                log.debug("Omitting properties for an object the token cannot access.", {
                    "object": obj,
                })
                continue

            for prop in properties.results:
                yield prop

    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=snapshot,
            tombstone=Property(_meta=Property.Meta(op="d"), type=""),
        )

    return SnapshotResource(
        name=Names.properties,
        model=Property,
        open=open,
        initial_config=ResourceConfig(
            name=Names.properties, interval=timedelta(days=1)
        ),
    )


def deal_pipelines(http: HTTPSession) -> Resource:

    async def snapshot(log: Logger) -> AsyncGenerator[DealPipeline, None]:
        items = await fetch_deal_pipelines(log, http)
        for item in items.results:
            yield item

    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=snapshot,
            tombstone=DealPipeline(
                _meta=DealPipeline.Meta(op="d"), createdAt=None, updatedAt=None
            ),
        )

    return SnapshotResource(
        name=Names.deal_pipelines,
        model=DealPipeline,
        open=open,
        initial_config=ResourceConfig(
            name=Names.deal_pipelines, interval=timedelta(minutes=5)
        ),
    )


def owners(http: HTTPSession) -> Resource:

    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(fetch_owners, http),
            tombstone=Owner(_meta=Owner.Meta(op="d"), createdAt=None, updatedAt=None),
        )

    return SnapshotResource(
        name=Names.owners,
        model=Owner,
        open=open,
        initial_config=ResourceConfig(name=Names.owners, interval=timedelta(minutes=5)),
    )


def email_events(http: HTTPSession) -> Resource:
    async def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        # Migrate from single-cursor state to REALTIME and DELAYED subtask state.
        if isinstance(state.inc, ResourceState.Incremental) and isinstance(state.inc.cursor, datetime):
            await _migrate_to_subtask_state(state, binding, task, state.inc.cursor)

        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes={
                REALTIME: functools.partial(
                    fetch_realtime_changes,
                    Names.email_events,
                    fetch_recent_email_events,
                    http,
                    True,  # email events do not include property history
                ),
                DELAYED: functools.partial(
                    fetch_delayed_changes,
                    Names.email_events,
                    fetch_delayed_email_events,
                    http,
                    True,
                ),
            },
            fetch_page=functools.partial(fetch_email_events_page, http),
        )

    cutoff = datetime.now(tz=UTC)

    return Resource(
        name=Names.email_events,
        key=["/id"],
        model=EmailEvent,
        open=open,
        initial_state=ResourceState(
            inc={
                REALTIME: ResourceState.Incremental(cursor=cutoff),
                DELAYED: ResourceState.Incremental(cursor=cutoff - DELAYED_LAG),
            },
            backfill=ResourceState.Backfill(next_page=None, cutoff=cutoff),
        ),
        initial_config=ResourceConfig(name=Names.email_events),
        schema_inference=True,
    )


def forms(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(fetch_forms, http),
            tombstone=Form(
                _meta=Form.Meta(op="d"),
                id="",
                formType="",
                createdAt=None,
                updatedAt=None,
            ),
        )

    return SnapshotResource(
        name=Names.forms,
        model=Form,
        open=open,
        initial_config=ResourceConfig(name=Names.forms, interval=timedelta(minutes=5)),
    )


def marketing_events(
    http: HTTPSession,
) -> SnapshotResource[MarketingEvent, ResourceConfig]:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(fetch_marketing_events, http),
        )

    return SnapshotResource(
        name=Names.marketing_events,
        open=open,
        initial_config=ResourceConfig(
            name=Names.marketing_events, interval=timedelta(minutes=5)
        ),
    )


def marketing_event_participants(
    http: HTTPSession,
) -> SnapshotResource[MarketingEventParticipant, ResourceConfig]:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(fetch_marketing_event_participants, http),
        )

    return SnapshotResource(
        name=Names.marketing_event_participants,
        open=open,
        initial_config=ResourceConfig(
            name=Names.marketing_event_participants, interval=timedelta(minutes=15)
        ),
    )


def form_submissions(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_form_submissions,
                http,
            ),
            fetch_page=functools.partial(
                fetch_form_submissions_page,
                http,
                FormIdCache(),
            ),
        )

    cutoff = dt_to_ms(datetime.now(tz=UTC) - FORM_SUBMISSIONS_LAG)

    return Resource(
        name=Names.form_submissions,
        key=["/formId", "/submittedAt"],
        model=FormSubmission,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=cutoff),
            backfill=ResourceState.Backfill(next_page=None, cutoff=cutoff),
        ),
        initial_config=ResourceConfig(
            name=Names.form_submissions, interval=timedelta(minutes=5)
        ),
        schema_inference=True,
    )


def marketing_emails(http: HTTPSession) -> Resource:
    async def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        # Migrate from single-cursor state to REALTIME and DELAYED subtask state.
        if isinstance(state.inc, ResourceState.Incremental) and isinstance(state.inc.cursor, datetime):
            await _migrate_to_subtask_state(state, binding, task, state.inc.cursor)

        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes={
                REALTIME: functools.partial(
                    fetch_realtime_changes,
                    Names.marketing_emails,
                    fetch_recent_marketing_emails,
                    http,
                    False,  # marketing emails do not include property history
                ),
                DELAYED: functools.partial(
                    fetch_delayed_changes,
                    Names.marketing_emails,
                    fetch_delayed_marketing_emails,
                    http,
                    False,
                ),
            },
            fetch_page=functools.partial(fetch_marketing_emails_page, http),
        )

    cutoff = datetime.now(tz=UTC)

    return Resource(
        name=Names.marketing_emails,
        key=["/id"],
        model=MarketingEmail,
        open=open,
        initial_state=ResourceState(
            inc={
                REALTIME: ResourceState.Incremental(cursor=cutoff),
                DELAYED: ResourceState.Incremental(cursor=cutoff - DELAYED_LAG),
            },
            backfill=ResourceState.Backfill(next_page=None, cutoff=cutoff),
        ),
        initial_config=ResourceConfig(name=Names.marketing_emails),
        schema_inference=True,
    )


def contact_lists(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(fetch_contact_lists, http),
            fetch_page=functools.partial(fetch_contact_lists_page, http),
        )

    started_at = datetime.now(tz=UTC)

    return Resource(
        name=Names.contact_lists,
        key=["/listId"],
        model=ContactList,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=started_at),
            backfill=ResourceState.Backfill(next_page=None, cutoff=started_at),
        ),
        initial_config=ResourceConfig(
            name=Names.contact_lists, interval=timedelta(hours=3)
        ),
        schema_inference=True,
    )


def contact_list_memberships(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(fetch_contact_list_memberships, http),
            fetch_page=functools.partial(fetch_contact_list_memberships_page, http),
        )

    started_at = datetime.now(tz=UTC)

    return Resource(
        name=Names.contact_list_memberships,
        key=["/listId", "/recordId"],
        model=ContactListMembership,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=started_at),
            backfill=ResourceState.Backfill(next_page=None, cutoff=started_at),
        ),
        initial_config=ResourceConfig(
            name=Names.contact_list_memberships, interval=timedelta(hours=3)
        ),
        schema_inference=True,
    )


def workflows(http: HTTPSession) -> Resource:
    async def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        # Migrate from single-cursor state to REALTIME and DELAYED subtask state.
        if isinstance(state.inc, ResourceState.Incremental) and isinstance(state.inc.cursor, datetime):
            await _migrate_to_subtask_state(state, binding, task, state.inc.cursor)

        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes={
                REALTIME: functools.partial(
                    fetch_realtime_changes,
                    Names.workflows,
                    fetch_recent_workflows,
                    http,
                    False,  # workflows do not include property history
                ),
                DELAYED: functools.partial(
                    fetch_delayed_changes,
                    Names.workflows,
                    fetch_delayed_workflows,
                    http,
                    False,
                ),
            },
            fetch_page=functools.partial(fetch_workflows_page, http),
        )

    cutoff = datetime.now(tz=UTC)

    return Resource(
        name=Names.workflows,
        key=["/id"],
        model=Workflow,
        open=open,
        initial_state=ResourceState(
            inc={
                REALTIME: ResourceState.Incremental(cursor=cutoff),
                DELAYED: ResourceState.Incremental(cursor=cutoff - DELAYED_LAG),
            },
            backfill=ResourceState.Backfill(next_page=None, cutoff=cutoff),
        ),
        initial_config=ResourceConfig(name=Names.workflows),
        schema_inference=True,
    )


def campaigns(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(fetch_campaigns, http),
            fetch_page=functools.partial(fetch_campaigns_page, http),
        )

    started_at = datetime.now(tz=UTC)

    return Resource(
        name=Names.campaigns,
        key=["/id"],
        model=Campaign,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=started_at),
            backfill=ResourceState.Backfill(next_page=None, cutoff=started_at),
        ),
        initial_config=ResourceConfig(name=Names.campaigns),
        schema_inference=True,
    )


def conversation_threads(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(fetch_conversation_threads, http),
            fetch_page=functools.partial(backfill_conversation_threads, http),
        )

    started_at = datetime.now(tz=UTC)

    return Resource(
        name=Names.conversation_threads,
        key=["/id"],
        model=ConversationThread,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=started_at),
            backfill=ResourceState.Backfill(next_page=None, cutoff=started_at),
        ),
        initial_config=ResourceConfig(
            name=Names.conversation_threads, interval=timedelta(minutes=5)
        ),
        schema_inference=True,
    )


def conversation_messages(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(fetch_conversation_messages, http),
            fetch_page=functools.partial(backfill_conversation_messages, http),
        )

    started_at = datetime.now(tz=UTC)

    return Resource(
        name=Names.conversation_messages,
        key=["/threadId", "/id"],
        model=ConversationMessage,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=started_at),
            backfill=ResourceState.Backfill(next_page=None, cutoff=started_at),
        ),
        initial_config=ResourceConfig(
            name=Names.conversation_messages, interval=timedelta(minutes=5)
        ),
        schema_inference=True,
    )


def conversation_inboxes(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(snapshot_conversation_inboxes, http),
            tombstone=ConversationInbox(_meta=ConversationInbox.Meta(op="d"), id=""),
        )

    return SnapshotResource(
        name=Names.conversation_inboxes,
        model=ConversationInbox,
        open=open,
        initial_config=ResourceConfig(
            name=Names.conversation_inboxes, interval=timedelta(minutes=5)
        ),
    )


def conversation_channels(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(snapshot_conversation_channels, http),
            tombstone=ConversationChannel(
                _meta=ConversationChannel.Meta(op="d"), id=""
            ),
        )

    return SnapshotResource(
        name=Names.conversation_channels,
        model=ConversationChannel,
        open=open,
        initial_config=ResourceConfig(
            name=Names.conversation_channels, interval=timedelta(minutes=5)
        ),
    )


def conversation_channel_accounts(http: HTTPSession) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(
                snapshot_conversation_channel_accounts, http
            ),
            tombstone=ConversationChannelAccount(
                _meta=ConversationChannelAccount.Meta(op="d"), id=""
            ),
        )

    return SnapshotResource(
        name=Names.conversation_channel_accounts,
        model=ConversationChannelAccount,
        open=open,
        initial_config=ResourceConfig(
            name=Names.conversation_channel_accounts, interval=timedelta(minutes=5)
        ),
    )
