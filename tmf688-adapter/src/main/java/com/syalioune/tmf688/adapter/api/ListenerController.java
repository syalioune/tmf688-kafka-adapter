package com.syalioune.tmf688.adapter.api;

import java.net.URI;
import java.security.Principal;
import java.util.List;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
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
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.syalioune.tmf688.adapter.api.model.Hub;
import com.syalioune.tmf688.adapter.api.model.HubCreate;
import com.syalioune.tmf688.adapter.hub.HubService;
import com.syalioune.tmf688.adapter.idempotency.Idempotency;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

/**
 * API level hubs (TMF688 {@code /hub}): listeners of the topic notifications TopicCreateEvent and TopicDeleteEvent.
 * Events published to a topic are delivered by the hubs of that topic, see {@link HubController}.
 */
@Tag(name = "listener")
@RestController
@RequestMapping({ApiPaths.BASE + "/hub", ApiPaths.LEGACY_BASE + "/hub"})
class ListenerController {

    private final HubService hubs;
    private final Idempotency idempotency;

    ListenerController(HubService hubs, Idempotency idempotency) {
        this.hubs = hubs;
        this.idempotency = idempotency;
    }

    @Operation(summary = "Register a listener of topic notifications")
    @ResponseStatus(HttpStatus.CREATED) // documentation only: the ResponseEntity sets it
    @PostMapping
    ResponseEntity<Hub> register(Tenant tenant,
            @RequestHeader(name = Idempotency.HEADER, required = false) String idempotencyKey,
            @Valid @RequestBody HubCreate request, Principal caller) {
        var result = idempotency.execute(tenant, caller, "POST /hub", idempotencyKey, request,
                attempt -> hubs.create(tenant, null, request, attempt.resourceId()),
                attempt -> hubs.created(null, attempt.resourceId(), request));
        Hub hub = result.value();
        return IdempotentResponses.created(URI.create(hub.href()), hub, result.replayed());
    }

    @Operation(summary = "List listeners of topic notifications")
    @GetMapping
    ResponseEntity<List<Hub>> list(Tenant tenant,
            @RequestParam(defaultValue = "0") @Min(0) int offset,
            @RequestParam(required = false) @Min(1) @Max(1000) Integer limit,
            @RequestParam(required = false) String fields, // see AttributeSelection
            HttpServletRequest request) {
        return HubPage.of(hubs.list(tenant, null), request, offset, limit);
    }

    @Operation(summary = "Get a listener and its connector status")
    @GetMapping("/{hubId}")
    Hub get(Tenant tenant, @PathVariable String hubId, @RequestParam(required = false) String fields) {
        return hubs.get(tenant, null, hubId);
    }

    @Operation(summary = "Unregister a listener")
    @ResponseStatus(HttpStatus.NO_CONTENT) // documentation only: the ResponseEntity sets it
    @DeleteMapping("/{hubId}")
    ResponseEntity<Void> unregister(Tenant tenant, @PathVariable String hubId) {
        hubs.delete(tenant, null, hubId);
        return ResponseEntity.noContent().build();
    }
}
