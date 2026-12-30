package com.syalioune.tmf688.adapter.api;

import java.net.URI;
import java.security.Principal;
import java.util.List;
import java.util.Set;

import jakarta.servlet.http.HttpServletRequest;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.syalioune.tmf688.adapter.api.model.Topic;
import com.syalioune.tmf688.adapter.api.model.TopicCreate;
import com.syalioune.tmf688.adapter.domain.AttributeFilter;
import com.syalioune.tmf688.adapter.idempotency.Idempotency;
import com.syalioune.tmf688.adapter.registry.TopicService;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

import tools.jackson.databind.json.JsonMapper;

@Tag(name = "topic")
@RestController
@RequestMapping({ApiPaths.BASE + "/topic", ApiPaths.LEGACY_BASE + "/topic"})
class TopicController {

    private final TopicService topics;

    private final Idempotency idempotency;

    private final JsonMapper mapper;

    private static final Set<String> FILTERABLE = Set.of("id", "href", "name", "contentQuery", "headerQuery",
            "@type", "@baseType", "@schemaLocation");
    private static final Set<String> RESERVED = Set.of("limit", "offset", "fields", "sort");

    TopicController(TopicService topics, Idempotency idempotency, JsonMapper mapper) {
        this.mapper = mapper;
        this.topics = topics;
        this.idempotency = idempotency;
    }

    @Operation(summary = "Create a topic")
    @ResponseStatus(HttpStatus.CREATED) // documentation only: the ResponseEntity sets it
    @PostMapping
    ResponseEntity<Topic> create(Tenant tenant,
            @RequestHeader(name = Idempotency.HEADER, required = false) String idempotencyKey,
            @Valid @RequestBody TopicCreate request, Principal caller) {
        var result = idempotency.execute(tenant, caller, "POST /topic", idempotencyKey, request,
                attempt -> topics.create(tenant, request, attempt.resourceId()),
                attempt -> topics.created(attempt.resourceId(), request));
        Topic topic = result.value();
        return IdempotentResponses.created(URI.create(topic.href()), topic, result.replayed());
    }

    @Operation(summary = "List topics", description = "Filter on first level attributes, e.g. name=a,b")
    @GetMapping
    ResponseEntity<List<Topic>> list(Tenant tenant,
                                     @RequestParam(required = false) String name, // documented; applied as a filter
                                     @RequestParam(defaultValue = "0") @Min(0) int offset,
                                     @RequestParam(defaultValue = "100") @Min(1) @Max(1000) int limit,
                                     @RequestParam(required = false) String fields, // see AttributeSelection
                                     HttpServletRequest request) {
        AttributeFilter filter = AttributeFilter.parse(request.getQueryString(), FILTERABLE, RESERVED);
        List<Topic> all = topics.list(tenant).stream().filter(t -> filter.test(mapper.valueToTree(t))).toList();
        List<Topic> page = all.stream().skip(offset).limit(limit).toList();
        return ResponseEntity.ok()
                .header("X-Total-Count", Integer.toString(all.size()))
                .header("X-Result-Count", Integer.toString(page.size()))
                .body(page);
    }

    @Operation(summary = "Get a topic")
    @GetMapping("/{id}")
    Topic get(Tenant tenant, @PathVariable String id, @RequestParam(required = false) String fields) {
        return topics.get(tenant, id);
    }

    @Operation(summary = "Delete a topic without hubs")
    @ResponseStatus(HttpStatus.NO_CONTENT) // documentation only: the ResponseEntity sets it
    @DeleteMapping("/{id}")
    ResponseEntity<Void> delete(Tenant tenant, @PathVariable String id) {
        topics.delete(tenant, id);
        return ResponseEntity.noContent().build();
    }
}
