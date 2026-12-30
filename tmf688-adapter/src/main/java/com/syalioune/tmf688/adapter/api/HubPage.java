package com.syalioune.tmf688.adapter.api;

import java.util.List;
import java.util.Set;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.http.ResponseEntity;

import com.syalioune.tmf688.adapter.api.model.Hub;
import com.syalioune.tmf688.adapter.domain.AttributeFilter;

import tools.jackson.databind.json.JsonMapper;

/** Filtering and paging shared by the two hub collections. */
final class HubPage {

    private static final Set<String> FILTERABLE =
            Set.of("id", "href", "callback", "query", "@type", "@baseType", "@schemaLocation");
    private static final Set<String> RESERVED = Set.of("limit", "offset", "fields", "sort");
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private HubPage() {
    }

    /** @param limit null returns everything from the offset */
    static ResponseEntity<List<Hub>> of(List<Hub> hubs, HttpServletRequest request, int offset, Integer limit) {
        AttributeFilter filter = AttributeFilter.parse(request.getQueryString(), FILTERABLE, RESERVED);
        List<Hub> matching = hubs.stream().filter(hub -> filter.test(MAPPER.valueToTree(hub))).toList();
        List<Hub> page = matching.stream().skip(offset).limit(limit == null ? Long.MAX_VALUE : limit).toList();
        return ResponseEntity.ok()
                .header("X-Total-Count", Integer.toString(matching.size()))
                .header("X-Result-Count", Integer.toString(page.size()))
                .body(page);
    }
}
