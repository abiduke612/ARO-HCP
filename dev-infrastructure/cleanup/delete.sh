#!/bin/bash

set -o errexit
set -o nounset
set -o pipefail
shopt -s inherit_errexit

: "${SUBSCRIPTION_ID:?SUBSCRIPTION_ID is required}"
: "${REGION:?REGION is required}"

# Usage: RESOURCE_GROUP=<resource-group-name> [DRY_RUN=true] ./cleanup-rg.sh
# 
# Deletes all resources in a resource group except those with locks.
# Handles dependencies by deleting resources in the proper order:
# 1. Remove NSP associations first
# 2. Delete private endpoints and DNS components (in dependency order)
# 3. Delete application and infrastructure resources (excluding VNETs/NSGs/DCRs/DCEs) - includes AKS clusters
# 4. Delete Data Collection Rules (DCRs) and Endpoints (DCEs) after AKS clusters are deleted
# 5. Delete Virtual Networks (to clean up subnet references to NSGs)
# 6. Delete Network Security Groups (after VNETs to ensure no subnet references remain)
#
# Environment variables:
#   RESOURCE_GROUP - Name of the resource group to clean up (required)
#   DRY_RUN        - Set to 'true' to preview actions without deleting (optional, default: false)

if [[ -z "${RESOURCE_GROUP:-}" ]]; then
    echo "Error: RESOURCE_GROUP environment variable is required"
    echo "Usage: RESOURCE_GROUP=<resource-group-name> [DRY_RUN=true] ./cleanup-rg.sh"
    exit 1
fi

DRY_RUN="${DRY_RUN:-false}"
PURGE_KEY_VAULTS="${PURGE_KEY_VAULTS:-false}"
case "$DRY_RUN:$PURGE_KEY_VAULTS" in
    true:true|true:false|false:true|false:false) ;;
    *) echo "DRY_RUN and PURGE_KEY_VAULTS must be true or false" >&2; exit 1 ;;
esac
export AZURE_CORE_ONLY_SHOW_ERRORS=true

target_group="/subscriptions/$SUBSCRIPTION_ID/resourceGroups/$RESOURCE_GROUP"
require_target_resource() {
    if [[ "${1,,}" != "${target_group,,}/providers/"* ]]; then
        echo "Resource is outside the cleanup target: $1" >&2
        exit 1
    fi
}

az account set --subscription "$SUBSCRIPTION_ID"

echo "🧹 Starting cleanup of resource group: $RESOURCE_GROUP"
if [[ "$DRY_RUN" == "true" ]]; then
    echo "🔍 DRY RUN MODE - No resources will actually be deleted"
fi

# Check if resource group exists
exists=$(az group exists --subscription "$SUBSCRIPTION_ID" --name "$RESOURCE_GROUP" --output tsv)
if [[ "$exists" == "false" ]]; then
    echo "⚠️ Resource group '$RESOURCE_GROUP' does not exist"
    exit 0
fi
[[ "$exists" == "true" ]]
group=$(az group show --subscription "$SUBSCRIPTION_ID" --name "$RESOURCE_GROUP" --output json)
jq -e --arg id "$target_group" --arg region "$REGION" \
    '(.id | ascii_downcase) == ($id | ascii_downcase) and (.location | ascii_downcase) == ($region | ascii_downcase)' <<< "$group" >/dev/null

inventory=$(az resource list --subscription "$SUBSCRIPTION_ID" --resource-group "$RESOURCE_GROUP" --output json)
ids=$(jq -r '.[].id' <<< "$inventory")
while IFS= read -r id; do
    [[ -z "$id" ]] && continue
    require_target_resource "$id"
done <<< "$ids"
private_zones=$(jq -r '.[] | select((.type | ascii_downcase) == "microsoft.network/privatednszones") | .name' <<< "$inventory")
while IFS= read -r zone; do
    [[ -z "$zone" ]] && continue
    links=$(az network private-dns link vnet list --subscription "$SUBSCRIPTION_ID" \
        --resource-group "$RESOURCE_GROUP" --zone-name "$zone" --output json)
    linked_vnets=$(jq -r '.[].virtualNetwork.id' <<< "$links")
    while IFS= read -r vnet; do
        [[ -z "$vnet" ]] && continue
        require_target_resource "$vnet"
    done <<< "$linked_vnets"
done <<< "$private_zones"

# Parent zones are shared across regions. Only the configured regional delegation
# whose nameservers match this child zone may be removed.
delegations='[]'
public_zones=$(jq -r '.[] | select((.type | ascii_downcase) == "microsoft.network/dnszones") | .name' <<< "$inventory")
while IFS= read -r zone; do
    [[ -z "$zone" ]] && continue
    : "${REGIONAL_DNS_LABEL:?REGIONAL_DNS_LABEL is required for public DNS cleanup}"
    parent_id=""
    for candidate in "${CX_PARENT_ZONE_ID:-}" "${SVC_PARENT_ZONE_ID:-}"; do
        candidate_name="${candidate##*/}"
        if [[ -n "$candidate" && "${zone,,}" == "${REGIONAL_DNS_LABEL,,}.${candidate_name,,}" ]]; then
            parent_id="$candidate"
            break
        fi
    done
    if [[ -z "$parent_id" || "$REGIONAL_DNS_LABEL" == */* || "$REGIONAL_DNS_LABEL" == *.* ]]; then
        echo "Public DNS zone does not match an explicit regional child of a configured parent: $zone" >&2
        exit 1
    fi
    IFS=/ read -r _ subscriptions parent_subscription groups parent_group providers namespace zone_type parent_zone <<< "$parent_id"
    if [[ "${subscriptions,,}" != subscriptions || "${groups,,}" != resourcegroups || "${providers,,}" != providers || "${namespace,,}" != microsoft.network || "${zone_type,,}" != dnszones || -z "$parent_zone" || "$parent_zone" == */* ]]; then
        echo "Invalid parent DNS zone ARM ID: $parent_id" >&2
        exit 1
    fi
    records=$(az network dns record-set ns list --subscription "$parent_subscription" \
        --resource-group "$parent_group" --zone-name "$parent_zone" --output json)
    record=$(jq -c --arg label "$REGIONAL_DNS_LABEL" '[.[] | select((.name | ascii_downcase) == ($label | ascii_downcase))] |
        if length == 0 then null elif length == 1 then .[0] else error("duplicate delegation") end' <<< "$records")
    if [[ "$record" == null ]]; then
        continue
    fi
    child=$(az network dns zone show --subscription "$SUBSCRIPTION_ID" --resource-group "$RESOURCE_GROUP" --name "$zone" --output json)
    jq -e --argjson child "$child" '
        (.etag | type == "string" and length > 0) and
        (.nsRecords | length > 0) and
        ([.nsRecords[].nsdname | ascii_downcase | rtrimstr(".")] | sort) ==
        ([$child.nameServers[] | ascii_downcase | rtrimstr(".")] | sort)' <<< "$record" >/dev/null
    delegations=$(jq -c --arg id "$parent_id/NS/$REGIONAL_DNS_LABEL" --arg etag "$(jq -r '.etag' <<< "$record")" \
        '. + [{id: $id, etag: $etag}]' <<< "$delegations")
done <<< "$public_zones"

# Function to log actions
log() {
    local level="$1"
    shift
    local message="$*"
    case "$level" in
        INFO) echo "(i) $message" ;;
        WARN) echo "(w) $message" ;;
        ERROR) echo "(!) $message" ;;
        SUCCESS) echo "(o) $message" ;;
        STEP) echo "(~) $message" ;;
    esac
}

# Function to list all resources in the resource group for debugging
list_all_resources() {
    log INFO "Listing all resources in resource group '$RESOURCE_GROUP':"
    az resource list --resource-group "$RESOURCE_GROUP" \
        --query "[].{Name:name, Type:type, Id:id}" \
        --output table 2>/dev/null || log ERROR "Failed to list resources"
}

# List all resources for debugging
if [[ "$DRY_RUN" == "true" ]]; then
    list_all_resources
fi

# Function to check if resource has locks
has_locks() {
    local resource_id="$1"
    local lock_count
    lock_count=$(az lock list --subscription "$SUBSCRIPTION_ID" --resource "$resource_id" --query "length(@)" --output tsv)
    [[ "$lock_count" -gt 0 ]]
}

# Function to safely delete resources with error handling and retries
safe_delete() {
    local resource_ids="$1"
    local description="$2"
    local max_retries="${3:-1}"

    if [[ -z "$resource_ids" ]]; then
        return 0
    fi

    log STEP "Deleting $description..."

    while IFS= read -r resource_id; do
        [[ -z "$resource_id" ]] && continue
        require_target_resource "$resource_id"

        lock_count=$(az lock list --subscription "$SUBSCRIPTION_ID" --resource "$resource_id" --query "length(@)" --output tsv)
        if [[ "$lock_count" -gt 0 ]]; then
            log WARN "Skipping locked resource: $resource_id"
            return 1
        fi

        local resource_name
        resource_name=$(basename "$resource_id")
        local resource_type
        resource_type=$(echo "$resource_id" | grep -o '/Microsoft\.[^/]*/[^/]*' | sed 's|^/||' || echo "Unknown")

        if [[ "$DRY_RUN" == "true" ]]; then
            log INFO "[DRY RUN] Would delete: $resource_name ($resource_type)"
        else
            log INFO "Deleting: $resource_name ($resource_type)"

            local attempt=1
            while [[ $attempt -le $max_retries ]]; do
                if [[ $attempt -gt 1 ]]; then
                    log INFO "Retry attempt $attempt for: $resource_name ($resource_type)"
                    sleep 10  # Wait between retries
                fi

                if az resource delete --subscription "$SUBSCRIPTION_ID" --ids "$resource_id" --output none; then
                    log SUCCESS "Deleted: $resource_name ($resource_type)"
                    break
                elif [[ $attempt -eq $max_retries ]]; then
                    log ERROR "Failed to delete after $max_retries attempts: $resource_name ($resource_type)"
                    return 1
                else
                    log WARN "Attempt $attempt failed for: $resource_name ($resource_type) (retrying...)"
                fi

                ((attempt++))
            done
        fi
    done <<< "$resource_ids"
}

# Function to get resource IDs by type
get_resources_by_type() {
    local resource_type="$1"
    az resource list --resource-group "$RESOURCE_GROUP" \
        --resource-type "$resource_type" \
        --query "[].id" \
        --output tsv
}

# Function to get resources by multiple types (OR condition)
get_resources_by_types() {
    local types=("$@")
    local all_resources=""
    local type
    local resources

    for type in "${types[@]}"; do
        resources=$(get_resources_by_type "$type")
        if [[ -n "$resources" ]]; then
            if [[ -n "$all_resources" ]]; then
                all_resources+=$'\n'
            fi
            all_resources+="$resources"
        fi
    done

    echo "$all_resources"
}

# Cluster deletion must succeed before removing networking or service dependencies.
clusters=$(get_resources_by_type "Microsoft.ContainerService/managedClusters")
safe_delete "$clusters" "AKS clusters"

# Step 1: Remove NSP (Network Security Perimeter) associations first
# This prevents dependency issues when deleting associated resources
log STEP "Step 1: Removing NSP associations"
nsp_ids=$(get_resources_by_type "Microsoft.Network/networkSecurityPerimeters")
if [[ -n "$nsp_ids" ]]; then
    while IFS= read -r nsp_id; do
        [[ -z "$nsp_id" ]] && continue
        require_target_resource "$nsp_id"

        lock_count=$(az lock list --subscription "$SUBSCRIPTION_ID" --resource "$nsp_id" --query "length(@)" --output tsv)
        if [[ "$lock_count" -gt 0 ]]; then
            log WARN "Skipping locked NSP: $nsp_id"
            exit 1
        fi

        if [[ "$DRY_RUN" == "true" ]]; then
            log INFO "[DRY RUN] Would delete NSP and associations: $(basename "$nsp_id")"
        else
            log INFO "Deleting NSP and associations: $(basename "$nsp_id")"
            if az network perimeter delete --subscription "$SUBSCRIPTION_ID" --yes --ids "$nsp_id" --output none; then
                log SUCCESS "Deleted NSP: $(basename "$nsp_id")"
            else
                log ERROR "Failed to delete NSP: $(basename "$nsp_id")"
                exit 1
            fi
        fi
    done <<< "$nsp_ids"
fi

# Step 2: Delete private endpoints and DNS zone components in correct dependency order
# Private DNS zones have complex dependencies that require careful ordering
#
# DEPENDENCY ISSUE EXPLANATION:
# Private DNS zones often fail to delete on the first attempt because of these dependencies:
# 1. privateDnsZoneGroups (link private endpoints to DNS zones)
# 2. privateEndpointConnections (connect endpoints to services)
# 3. privateEndpoints (the actual endpoints)
# 4. virtualNetworkLinks (link DNS zones to VNets)
# 5. privateLinkServices (the backend services)
# 6. privateDnsZones (the DNS zones themselves)
# 7. publicDnsZones delegations from parent zones
#
# Azure's eventual consistency model means these resources may not appear
# as "ready for deletion" immediately, requiring retries for DNS zones.
#
log STEP "Step 2: Deleting private endpoints and DNS components"

# Step 2a: Remove private DNS zone groups first (these link private endpoints to DNS zones)
log STEP "Step 2a: Removing private DNS zone groups"
dns_zone_groups=$(az resource list --resource-group "$RESOURCE_GROUP" \
    --resource-type "Microsoft.Network/privateEndpoints/privateDnsZoneGroups" \
    --query "[].id" \
    --output tsv)
safe_delete "$dns_zone_groups" "private DNS zone groups"

# Step 2b: Delete private endpoint connections
log STEP "Step 2b: Deleting private endpoint connections"
private_endpoint_connections=$(get_resources_by_type "Microsoft.Network/privateEndpointConnections")
safe_delete "$private_endpoint_connections" "private endpoint connections"

# Step 2c: Delete private endpoints themselves
log STEP "Step 2c: Deleting private endpoints"
private_endpoints=$(get_resources_by_type "Microsoft.Network/privateEndpoints")
safe_delete "$private_endpoints" "private endpoints"

# Step 2d: Delete virtual network links from private DNS zones
# These must be removed before the DNS zones themselves can be deleted
log STEP "Step 2d: Removing virtual network links from private DNS zones"
vnet_links=$(az resource list --resource-group "$RESOURCE_GROUP" \
    --resource-type "Microsoft.Network/privateDnsZones/virtualNetworkLinks" \
    --query "[].id" \
    --output tsv)
safe_delete "$vnet_links" "private DNS zone virtual network links"

# Step 2e: Delete private link services
log STEP "Step 2e: Deleting private link services"
private_link_services=$(get_resources_by_type "Microsoft.Network/privateLinkServices")
safe_delete "$private_link_services" "private link services"

# Step 2f: Finally delete private DNS zones (now that all dependencies are removed)
log STEP "Step 2f: Deleting private DNS zones"
private_dns_zones=$(get_resources_by_type "Microsoft.Network/privateDnsZones")
safe_delete "$private_dns_zones" "private DNS zones" 3  # Use 3 retries for DNS zones

# Verify private DNS zones are deleted
remaining_dns_zones=$(get_resources_by_type "Microsoft.Network/privateDnsZones")
if [[ -n "$remaining_dns_zones" ]] && [[ "$DRY_RUN" != "true" ]]; then
    log WARN "Some private DNS zones still remain after cleanup attempts:"
    while IFS= read -r zone_id; do
        [[ -z "$zone_id" ]] && continue
        log WARN "  - $(basename "$zone_id")"
    done <<< "$remaining_dns_zones"
    log INFO "These may require manual intervention or additional cleanup cycles"
fi

# Step 2g: Remove only the prevalidated regional NS records from shared parents.
delegation_rows=$(jq -r '.[] | [.id, .etag] | @tsv' <<< "$delegations")
while IFS=$'\t' read -r delegation_id etag; do
    [[ -z "$delegation_id" ]] && continue
    if [[ "$DRY_RUN" == true ]]; then
        log INFO "[DRY RUN] Would remove delegation: $delegation_id"
    else
        az network dns record-set ns delete --ids "$delegation_id" --if-match "$etag" --yes
    fi
done <<< "$delegation_rows"

# Step 3: Delete remaining application and infrastructure resources (excluding VNETs/NSGs, DCRs/DCEs, and Container Instances)
# These resources can be safely deleted after handling private networking
# Note: Skip container instances since this script may be running inside one
log STEP "Step 3: Deleting application and infrastructure resources (excluding networking, monitoring, and container instances)"
all_resources=$(az resource list --subscription "$SUBSCRIPTION_ID" --resource-group "$RESOURCE_GROUP" --query "[].id" --output tsv)
non_network_resources=""
while IFS= read -r resource_id; do
    [[ -z "$resource_id" ]] && continue
    # Skip VNETs, NSGs, DCRs, DCEs, and Container Instances - these will be handled in later steps or left to avoid self-deletion
    if [[ "$resource_id" != *"/Microsoft.Network/virtualNetworks/"* ]] && \
       [[ "$resource_id" != *"/Microsoft.Network/networkSecurityGroups/"* ]] && \
       [[ "$resource_id" != *"/Microsoft.Insights/dataCollectionRules/"* ]] && \
       [[ "$resource_id" != *"/Microsoft.Insights/dataCollectionEndpoints/"* ]] && \
       [[ "$resource_id" != *"/Microsoft.ContainerInstance/containerGroups/"* ]]; then
        if [[ -n "$non_network_resources" ]]; then
            non_network_resources+=$'\n'
        fi
        non_network_resources+="$resource_id"
    fi
done <<< "$all_resources"

if [[ -n "$non_network_resources" ]]; then
    safe_delete "$non_network_resources" "application and infrastructure resources"
else
    log INFO "No non-networking/monitoring resources found"
fi

# Step 4: Delete Data Collection Rules (DCRs) and Endpoints (DCEs) after AKS clusters are gone
# Note: DCR Associations are not standalone resources - they're properties of other resources
# and should be cleaned up when the associated resources (like AKS clusters) are deleted
log STEP "Step 4a: Deleting Data Collection Rules"
dcrs=$(get_resources_by_type "Microsoft.Insights/dataCollectionRules")
safe_delete "$dcrs" "Data Collection Rules" 3

log STEP "Step 4b: Deleting Data Collection Endpoints"
dces=$(get_resources_by_type "Microsoft.Insights/dataCollectionEndpoints")
safe_delete "$dces" "Data Collection Endpoints" 3

# Step 5: Delete Virtual Networks
# VNETs must be deleted before NSGs since subnets may reference NSGs
log STEP "Step 5: Deleting Virtual Networks"
vnets=$(get_resources_by_type "Microsoft.Network/virtualNetworks")
safe_delete "$vnets" "Virtual Networks"

# Step 6: Delete Network Security Groups
# NSGs are deleted after VNETs to ensure subnet references are cleaned up
log STEP "Step 6: Deleting Network Security Groups"
nsgs=$(get_resources_by_type "Microsoft.Network/networkSecurityGroups")
safe_delete "$nsgs" "Network Security Groups"

# Step 7: Purge soft-deleted Key Vaults
# Key Vaults with soft delete enabled go into a "deleted" state and need to be purged
log STEP "Step 7: Purging soft-deleted Key Vaults"

# Get list of all soft-deleted vault names filtered by resource group
# Note: The original query was filtering by resource group, but this can be problematic if the vaults were deleted from different resource groups
# TODO: Switch around the query to filter by resource group when needed
# deleted_vaults=$(az keyvault list-deleted --query "[?contains(properties.vaultId, '/resourceGroups/$RESOURCE_GROUP/')].name" --output tsv 2>/dev/null || echo "")
deleted_vaults=""
if [[ "$PURGE_KEY_VAULTS" == true ]]; then
    vaults=$(az keyvault list-deleted --subscription "$SUBSCRIPTION_ID" --output json)
    deleted_vaults=$(jq -r --arg prefix "${target_group,,}/providers/microsoft.keyvault/vaults/" \
        '.[] | select((.properties.vaultId | ascii_downcase | startswith($prefix))) | [.name, .properties.location] | @tsv' <<< "$vaults")
fi

if [[ -n "$deleted_vaults" ]]; then
    while IFS=$'\t' read -r vault_name vault_location; do
        [[ -z "$vault_name" ]] && continue

        if [[ "$DRY_RUN" == "true" ]]; then
            log INFO "[DRY RUN] Would purge Key Vault: $vault_name"
        else
            log INFO "Purging Key Vault: $vault_name"

            attempt=1
            max_retries=3
            while [[ $attempt -le $max_retries ]]; do
                if [[ $attempt -gt 1 ]]; then
                    log INFO "Retry attempt $attempt for: $vault_name"
                    sleep 10  # Wait between retries
                fi

                # Capture error output from az keyvault purge
                purge_result=0
                error_output=$(az keyvault purge --subscription "$SUBSCRIPTION_ID" --name "$vault_name" --location "$vault_location" 2>&1) || purge_result=$?

                if [[ $purge_result -eq 0 ]]; then
                    log SUCCESS "Purged Key Vault: $vault_name"
                    break
                elif [[ $attempt -eq $max_retries ]]; then
                    log ERROR "Failed to purge after $max_retries attempts: $vault_name"
                    log ERROR "Last error: $error_output"
                    exit 1
                else
                    log WARN "Attempt $attempt failed for: $vault_name (retrying...)"
                    log WARN "Error: $error_output"
                fi

                ((attempt++))
            done
        fi
    done <<< "$deleted_vaults"
else
    log INFO "No soft-deleted Key Vaults found from this resource group"
fi

# Final summary

log STEP "Cleanup completed for resource group: $RESOURCE_GROUP"

# Check what's left
remaining_count=$(az resource list --subscription "$SUBSCRIPTION_ID" --resource-group "$RESOURCE_GROUP" --query "length([?type!='Microsoft.ContainerInstance/containerGroups'])" --output tsv)
locked_count=0

if [[ "$remaining_count" -eq 0 ]]; then
    log SUCCESS "All resources have been deleted from the resource group"
elif [[ "$locked_count" -gt 0 ]]; then
    log INFO "Resource group cleanup completed. $remaining_count resources remain (including $locked_count locked resources)"
else
    log WARN "Resource group cleanup completed. $remaining_count resources remain"
    log INFO "Some resources may have failed to delete due to dependencies or errors"
    [[ "$DRY_RUN" == true ]] || exit 1
fi
