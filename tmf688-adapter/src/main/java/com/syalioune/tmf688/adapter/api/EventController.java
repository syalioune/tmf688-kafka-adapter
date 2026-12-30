package com.syalioune.tmf688.adapter.api;

import java.net.URI;
import java.security.Principal;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.domain.EventFilter;
import com.syalioune.tmf688.adapter.domain.EventQueryParser;
import com.syalioune.tmf688.adapter.domain.AttributeFilter;
import com.syalioune.tmf688.adapter.domain.FilterField;
import com.syalioune.tmf688.adapter.event.EventPublisher;
import com.syalioune.tmf688.adapter.event.EventReader;
import com.syalioune.tmf688.adapter.idempotency.Idempotency;
import com.syalioune.tmf688.adapter.registry.TopicEntry;
import com.syalioune.tmf688.adapter.registry.TopicService;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.Parameters;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

@Tag(name = "event")
@RestController
@RequestMapping({ApiPaths.BASE + "/topic/{topicId}/event", ApiPaths.LEGACY_BASE + "/topic/{topicId}/event"})
class EventController {

    /** Query parameters that are not filter criteria. */
    private static final Set<String> RESERVED = Set.of("limit", "offset", "fields", "sort");
    /** First level attributes without a record header: filtered on the stored JSON, not usable in hub queries. */
    private static final Set<String> BODY_ATTRIBUTES = Set.of("id", "href", "eventId", "eventTime", "timeOcurred",
            "description", "@type", "@baseType", "@schemaLocation");
    private static final Set<String> NOT_HEADERS = union(RESERVED, BODY_ATTRIBUTES);
    private static final Set<String> NOT_BODY = union(RESERVED,
            Arrays.stream(FilterField.values()).map(FilterField::attribute).collect(Collectors.toSet()));

    private static Set<String> union(Set<String> first, Set<String> second) {
        return Stream.concat(first.stream(), second.stream()).collect(Collectors.toSet());
    }

    private final TopicService topics;
    private final EventPublisher publisher;
    private final EventReader reader;
    private final Tmf688Properties.Events config;
    private final Idempotency idempotency;

    EventController(TopicService topics, EventPublisher publisher, EventReader reader, Idempotency idempotency,
                    Tmf688Properties props) {
        this.idempotency = idempotency;
        this.topics = topics;
        this.publisher = publisher;
        this.reader = reader;
        this.config = props.events();
    }

    /** Publish an Event (TMF688 "createEvent"). Returns once the event is durably written to Kafka. */
    @Operation(summary = "Publish an event", requestBody = @io.swagger.v3.oas.annotations.parameters.RequestBody(
            required = true,
            description = "TMF688 Event. eventType and event are mandatory; other attributes are kept as sent.",
            content = @Content(mediaType = "application/json",
                    schema = @io.swagger.v3.oas.annotations.media.Schema(type = "object"),
                    examples = @ExampleObject("""
                            {"eventType":"ProductCreateEvent","domain":"Commercial","priority":"1",
                             "event":{"product":{"id":"P-42"}}}"""))))
    @ApiResponse(responseCode = "201", description = "Stored in Kafka", content = @Content(
            mediaType = "application/json",
            schema = @io.swagger.v3.oas.annotations.media.Schema(type = "object")))
    @PostMapping
    ResponseEntity<ObjectNode> publish(Tenant tenant, @PathVariable String topicId,
            @RequestHeader(name = Idempotency.HEADER, required = false) String idempotencyKey,
            @RequestBody JsonNode event, Principal caller) {
        TopicEntry topic = topics.require(tenant, topicId);
        // Publishing completes the body in place, so the replay works on its own copy of the original.
        JsonNode original = event.deepCopy();
        var result = idempotency.execute(tenant, caller, "POST /topic/" + topicId + "/event", idempotencyKey, original,
                attempt -> publisher.publish(topic, event, attempt.resourceId(), attempt.at()),
                attempt -> publisher.prepare(topic, original, attempt.resourceId(), attempt.at()));
        ObjectNode published = result.value();
        return IdempotentResponses.created(URI.create(published.get("href").asString()), published, result.replayed());
    }

    /** One recent event by id. Only the tail of the topic is searched, see {@link EventReader}. */
    @Operation(summary = "Get a recent event by id")
    @ApiResponse(responseCode = "200", description = "The event", content = @Content(mediaType = "application/json",
            schema = @io.swagger.v3.oas.annotations.media.Schema(type = "object")))
    @GetMapping("/{eventId}")
    JsonNode get(Tenant tenant, @PathVariable String topicId, @PathVariable String eventId,
                 @RequestParam(required = false) String fields) { // see AttributeSelection
        TopicEntry topic = topics.require(tenant, topicId);
        return reader.findById(topic, eventId).orElseThrow(() -> ApiException.notFound("Event", eventId));
    }

    /**
     * Most recent events, newest first. Filter with the hub query grammar as query parameters, e.g.
     * {@code ?eventType=ProductCreateEvent,ProductDeleteEvent&domain=Commercial&limit=20}.
     */
    @Operation(summary = "List recent events, newest first")
    @Parameters({
            @Parameter(name = "eventType", in = ParameterIn.QUERY, description = "Comma separated values; use eventType!= to exclude"),
            @Parameter(name = "domain", in = ParameterIn.QUERY, description = "Comma separated values; use domain!= to exclude"),
            @Parameter(name = "priority", in = ParameterIn.QUERY, description = "Comma separated values; use priority!= to exclude"),
            @Parameter(name = "correlationId", in = ParameterIn.QUERY, description = "Comma separated values; use correlationId!= to exclude"),
            @Parameter(name = "title", in = ParameterIn.QUERY, description = "Comma separated values; use title!= to exclude")})
    @ApiResponse(responseCode = "200", description = "Matching events", content = @Content(mediaType = "application/json",
            array = @io.swagger.v3.oas.annotations.media.ArraySchema(
                    schema = @io.swagger.v3.oas.annotations.media.Schema(type = "object"))))
    @GetMapping
    ResponseEntity<List<JsonNode>> list(Tenant tenant, @PathVariable String topicId,
                                        @RequestParam(required = false) Integer limit,
                                        @RequestParam(defaultValue = "0") int offset,
                                        @RequestParam(required = false) String fields, // see AttributeSelection
                                        HttpServletRequest request) {
        TopicEntry topic = topics.require(tenant, topicId);
        int effectiveLimit = limit == null ? config.defaultRetrieveLimit() : limit;
        if (effectiveLimit < 1 || effectiveLimit > config.maxRetrieveLimit()) {
            throw ApiException.badRequest("limit must be between 1 and " + config.maxRetrieveLimit());
        }
        if (offset < 0) {
            throw ApiException.badRequest("offset must not be negative");
        }
        EventFilter filter = EventQueryParser.parseRequestQuery(request.getQueryString(), NOT_HEADERS);
        AttributeFilter attributes = AttributeFilter.parse(request.getQueryString(), BODY_ATTRIBUTES, NOT_BODY);
        List<JsonNode> events = reader.latest(topic, filter, attributes, offset, effectiveLimit);
        return ResponseEntity.ok()
                .header("X-Result-Count", Integer.toString(events.size()))
                .body(events);
    }
}
