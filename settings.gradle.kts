rootProject.name = "kariz-sdk-java"

plugins {
    id("com.gradleup.nmcp.settings") version "1.6.2"
}

nmcpSettings {
    centralPortal {
        username = providers.gradleProperty("centralPortalUsername")
            .orElse(providers.environmentVariable("CENTRAL_PORTAL_USERNAME"))
            .orElse("")
            .get()
        password = providers.gradleProperty("centralPortalPassword")
            .orElse(providers.environmentVariable("CENTRAL_PORTAL_PASSWORD"))
            .orElse("")
            .get()
        // Uploads to Central Portal for review, then click "Publish" on the portal UI.
        // Pass -PcentralPublishingType=AUTOMATIC to publish immediately after validation.
        publishingType = providers.gradleProperty("centralPublishingType").orElse("USER_MANAGED").get()
        publicationName = "kariz-sdk"
    }
}
