package com.syalioune.tmf688.adapter.config;

import java.util.Map;

import io.swagger.v3.core.converter.ModelConverters;
import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import io.swagger.v3.oas.models.media.Content;
import io.swagger.v3.oas.models.media.MediaType;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import io.swagger.v3.oas.models.servers.Server;

import org.springdoc.core.customizers.OpenApiCustomizer;
import org.springdoc.core.utils.SpringDocUtils;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.syalioune.tmf688.adapter.api.model.TmfError;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

/** Runtime OpenAPI document: {@code /v3/api-docs}, UI at {@code /swagger-ui.html}. */
@Configuration(proxyBeanMethods = false)
public class OpenApiConfiguration {

    private static final String BEARER = "bearer";

    static {
        // Resolved by the server, not a request parameter.
        SpringDocUtils.getConfig().addRequestWrapperToIgnore(Tenant.class);
    }

    @Bean
    OpenAPI tmf688OpenApi(Tmf688Properties props) {
        OpenAPI api = new OpenAPI()
                .info(new Info()
                        .title("TMF688 Event Management API")
                        .version("4.0.0")
                        .description("TMF688 v4 Topic, Event and Hub resources on Apache Kafka. "
                                + "Not affiliated with or certified by TM Forum.")
                        .license(new License().name("Apache-2.0")
                                .url("https://www.apache.org/licenses/LICENSE-2.0")))
                .addServersItem(new Server().url(props.api().publicBaseUrl()));
        if (props.security().enabled()) {
            api.components(new Components().addSecuritySchemes(BEARER, new SecurityScheme()
                            .type(SecurityScheme.Type.HTTP)
                            .scheme(BEARER)
                            .bearerFormat("JWT")
                            .description("OIDC access token from " + props.security().issuerUri())))
                    .addSecurityItem(new SecurityRequirement().addList(BEARER));
        }
        return api;
    }

    /** Every operation can fail with a TMF630 Error. */
    @Bean
    OpenApiCustomizer tmfErrorResponses() {
        return api -> {
            Map<String, Schema> schemas = ModelConverters.getInstance().read(TmfError.class);
            schemas.forEach(api.getComponents()::addSchemas);
            ApiResponse error = new ApiResponse()
                    .description("TMF630 Error")
                    .content(new Content().addMediaType("application/json", new MediaType()
                            .schema(new Schema<>().$ref("#/components/schemas/TmfError"))));
            api.getPaths().values().forEach(path -> path.readOperations()
                    .forEach(operation -> operation.getResponses().setDefault(error)));
        };
    }
}
