/*
 * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 */
package com.marklogic.spark.core;

import com.marklogic.spark.ConnectorException;

import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;

/**
 * Validates the location of external services that the connector sends authenticated requests to, so that a
 * misconfigured or malicious job cannot use the connector to reach loopback, link-local (e.g. cloud instance metadata
 * services), or other non-routable addresses (SSRF).
 *
 * @since 3.2.0
 */
public abstract class ExternalServiceValidator {

    // AWS IMDS IPv6 endpoint; it is a unique local address and thus not caught by the standard address checks.
    private static final String AWS_IMDS_IPV6 = "fd00:ec2:0:0:0:0:0:254";

    /**
     * Requires the URL to be a well-formed HTTPS URL with a host that does not resolve to a blocked address.
     */
    public static void validateHttpsUrl(String optionName, String url) {
        final URI uri;
        try {
            uri = new URI(url.trim());
        } catch (Exception e) {
            throw new ConnectorException(String.format("Invalid value for option %s: %s; cause: %s",
                optionName, url, e.getMessage()), e);
        }

        if (!"https".equalsIgnoreCase(uri.getScheme())) {
            throw new ConnectorException(String.format("Invalid value for option %s: %s; the URL must use https.",
                optionName, url));
        }
        validateHost(optionName, uri.getHost());
    }

    /**
     * Requires the host to be non-empty and to not be, or resolve to, a loopback, link-local, wildcard, or multicast
     * address. A host that cannot be resolved is not rejected here, as no connection can be made to it.
     */
    public static void validateHost(String optionName, String host) {
        if (host == null || host.trim().isEmpty()) {
            throw new ConnectorException(String.format("Invalid value for option %s: a host is required.", optionName));
        }

        final InetAddress[] addresses;
        try {
            addresses = InetAddress.getAllByName(host.trim());
        } catch (UnknownHostException e) {
            return;
        }

        for (InetAddress address : addresses) {
            if (isBlocked(address)) {
                throw new ConnectorException(String.format("Invalid value for option %s: host '%s' resolves to %s, " +
                    "which is a loopback, link-local, or otherwise non-routable address and is not allowed.",
                    optionName, host, address.getHostAddress()));
            }
        }
    }

    private static boolean isBlocked(InetAddress address) {
        return address.isAnyLocalAddress() ||
            address.isLoopbackAddress() ||
            address.isLinkLocalAddress() ||
            address.isMulticastAddress() ||
            AWS_IMDS_IPV6.equals(address.getHostAddress());
    }

    private ExternalServiceValidator() {
    }
}
