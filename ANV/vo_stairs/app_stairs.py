#!/usr/bin/env python
# -*- coding: utf-8 -*-
import logging
import asyncio
import aiohttp
import os
import time
import json

from kafka import KafkaProducer
from kafka.errors import KafkaError, TopicAuthorizationFailedError, NoBrokersAvailable, SaslAuthenticationFailedError, KafkaTimeoutError

bridge_healthy = False

# initialize properties with default values (from europallet_dpp_aas.json)
product_model_init = {
    "modelName": "Precast Technical Stairs",
    "description": "Precast vertical communication element",
    "usePurpose": "Reduce construction time",
    "manufacturerName": "ANV / PIAP",
    "durabilityMinYears": 50,
    "durabilityMaxYears": 75,
    "repairability": 3,
    "material": "3D printed concrete",
}

registered_values_init = {
    "partNumber": "ANV-STAIRS-01",
    "manufacturingDate": "2026-01-01",
    "dimensions": "2.1 x 0.35 x 0.8 m",
    "totalCost": 1157.0,
    "manufacturingCarbonFootprint": 167.1
}

lifecycle_init = {
    "status": "manufactured",
    "condition": "new",
    "currentLocation": "construction_site",
    "lifecycleCarbonFootprint": registered_values_init["manufacturingCarbonFootprint"]
}

VALID_STATUSES = {
    "designed",
    "manufactured",
    "installed",
    "in_use",
    "maintenance",
    "repaired",
    "retired",
    "recycled"
}

VALID_CONDITIONS = {
    "new",
    "good",
    "worn",
    "damaged",
    "repaired"
}

# Base URL for bridge communication
BASE_URL = "https://unimaas.odins.es/dpp/vo-wot-ngsi-ld"

logging.basicConfig()
LOGGER = logging.getLogger()
LOGGER.setLevel(logging.INFO)


# publish to Kafka topic using SASL_PLAINTEXT security protocols.
KAFKA_TOPIC = f'{registered_values_init["partNumber"]}-updates'
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
KAFKA_USERNAME = os.getenv("KAFKA_PUBLISHER_USERNAME", "publisher")
KAFKA_PASSWORD = os.getenv("KAFKA_PUBLISHER_PASSWORD")

if not KAFKA_PASSWORD:
    raise RuntimeError("Missing environment variable: KAFKA_PUBLISHER_PASSWORD")

def _init_producer():
    try:
        p = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            security_protocol='SASL_PLAINTEXT',
            sasl_mechanism='SCRAM-SHA-512',
            sasl_plain_username=KAFKA_USERNAME,
            sasl_plain_password=KAFKA_PASSWORD,
            api_version=(2, 6),
            max_block_ms=5000,
        )
        logging.getLogger('kafka').setLevel(logging.CRITICAL)
        # Metadata request: with auto.create.topics.enable=true and the
        # publisher's CREATE cluster ACL, this creates the VO topic on deploy.
        p.partitions_for(KAFKA_TOPIC)
        return p
    except KafkaTimeoutError:
        LOGGER.error("Kafka authentication failed for user '%s'.", KAFKA_USERNAME)
    except NoBrokersAvailable:
        LOGGER.error("Kafka broker not reachable at '%s'.", KAFKA_BOOTSTRAP)
    except SaslAuthenticationFailedError:
        LOGGER.error("Kafka authentication failed for user '%s'.", KAFKA_USERNAME)
    except Exception as e:
        LOGGER.error("Failed to initialize Kafka producer: %s", e)
    finally:
        logging.getLogger('kafka').setLevel(logging.WARNING)
    return None

producer = _init_producer()

def on_send_error(excp):
    if isinstance(excp, TopicAuthorizationFailedError):
        LOGGER.error("Authorization failed: user '%s' cannot produce to topic '%s'.", KAFKA_USERNAME, KAFKA_TOPIC)
    elif isinstance(excp, (SaslAuthenticationFailedError, KafkaTimeoutError)):
        LOGGER.error("Authentication failed for user '%s'.", KAFKA_USERNAME)
    else:
        LOGGER.error("Failed to send message to Kafka: %s", excp)

# Action handlers
async def getProductInfo_handler(params):
    return {
        "product_model": await exposed_thing.read_property("product_model"),
        "registered_values": await exposed_thing.read_property("registered_values"),
        "lifecycle": await exposed_thing.read_property("lifecycle")
    }

async def updateLocation_handler(params):
    new_location = params["input"].get("newLocation")
    if not new_location:
        return {
            "result": False,
            "message": "Missing newLocation in input"
        }
    current = await exposed_thing.read_property("lifecycle")
    current["currentLocation"] = new_location
    await exposed_thing.write_property("lifecycle", current)
    LOGGER.info("Updated location: %s", new_location)
    exposed_thing.emit_event("locationUpdated", new_location)

    return {
        "result": True,
        "message": f"Location updated to {new_location}"
    }

async def updateStatus_handler(params):
    new_status = params["input"].get("status")
    if not new_status:
        return {
            "result": False,
            "message": "Missing status in input"
        }

    if new_status not in VALID_STATUSES:
        return {
            "result": False,
            "message": f"Invalid status '{new_status}'. Allowed values are: {sorted(VALID_STATUSES)}"
        }

    current = await exposed_thing.read_property("lifecycle")
    current["status"] = new_status
    await exposed_thing.write_property("lifecycle", current)
    LOGGER.info("Updated status: %s", new_status)
    exposed_thing.emit_event("statusUpdated", new_status)

    return {
        "result": True,
        "message": f"Status updated to {new_status}"
    }

async def updateCondition_handler(params):
    new_condition = params["input"].get("condition")
    if not new_condition:
        return {
            "result": False,
            "message": "Missing condition in input"
        }

    if new_condition not in VALID_CONDITIONS:
        return {
            "result": False,
            "message": f"Invalid condition '{new_condition}'. Allowed values are: {sorted(VALID_CONDITIONS)}"
        }

    current = await exposed_thing.read_property("lifecycle")
    current["condition"] = new_condition
    await exposed_thing.write_property("lifecycle", current)
    LOGGER.info("Updated condition: %s", new_condition)
    exposed_thing.emit_event("conditionUpdated", new_condition)

    return {
        "result": True,
        "message": f"Condition updated to {new_condition}"
    }

async def updateLifecycleCarbonFootprint_handler(params):
    new_lifecycle_carbon_footprint = params["input"].get("lifecycleCarbonFootprint")
    if new_lifecycle_carbon_footprint is None:
        return {
            "result": False,
            "message": "Missing lifecycleCarbonFootprint in input"
        }

    if not isinstance(new_lifecycle_carbon_footprint, (int, float)) or new_lifecycle_carbon_footprint < 0:
        return {
            "result": False,
            "message": "lifecycleCarbonFootprint must be a non-negative number"
        }

    current = await exposed_thing.read_property("lifecycle")
    current["lifecycleCarbonFootprint"] = new_lifecycle_carbon_footprint
    await exposed_thing.write_property("lifecycle", current)
    LOGGER.info("Updated lifecycleCarbonFootprint: %f", new_lifecycle_carbon_footprint)
    exposed_thing.emit_event("lifecycleCarbonFootprintUpdated", new_lifecycle_carbon_footprint)

    return {
        "result": True,
        "message": f"lifecycleCarbonFootprint updated to {new_lifecycle_carbon_footprint}"
    }

async def updateInstallationDate_handler(params):
    installation_date = params["input"].get("installationDate")
    if not installation_date:
        return {
            "result": False,
            "message": "Missing installationDate in input"
        }

    current = await exposed_thing.read_property("lifecycle")
    current["installationDate"] = installation_date
    await exposed_thing.write_property("lifecycle", current)
    LOGGER.info("Updated installationDate: %s", installation_date)
    exposed_thing.emit_event("installationDateUpdated", installation_date)

    return {
        "result": True,
        "message": f"installationDate updated to {installation_date}"
    }

async def updateLastMaintenanceDate_handler(params):
    last_maintenance_date = params["input"].get("lastMaintenanceDate")
    if not last_maintenance_date:
        return {
            "result": False,
            "message": "Missing lastMaintenanceDate in input"
        }

    current = await exposed_thing.read_property("lifecycle")
    current["lastMaintenanceDate"] = last_maintenance_date
    await exposed_thing.write_property("lifecycle", current)
    LOGGER.info("Updated lastMaintenanceDate: %s", last_maintenance_date)
    exposed_thing.emit_event("lastMaintenanceDateUpdated", last_maintenance_date)

    return {
        "result": True,
        "message": f"lastMaintenanceDate updated to {last_maintenance_date}"
    }

async def updateEndOfLifeStatus_handler(params):
    end_of_life_status = params["input"].get("endOfLifeStatus")
    if not end_of_life_status:
        return {
            "result": False,
            "message": "Missing endOfLifeStatus in input"
        }
    if end_of_life_status not in VALID_END_OF_LIFE_STATUSES:
        return {
            "result": False,
            "message": f"Invalid endOfLifeStatus '{end_of_life_status}'. Allowed values are: {sorted(VALID_END_OF_LIFE_STATUSES)}"
        }

    current = await exposed_thing.read_property("lifecycle")
    current["endOfLifeStatus"] = end_of_life_status
    await exposed_thing.write_property("lifecycle", current)
    LOGGER.info("Updated endOfLifeStatus: %s", end_of_life_status)
    exposed_thing.emit_event("endOfLifeStatusUpdated", end_of_life_status)

    return {
        "result": True,
        "message": f"endOfLifeStatus updated to {end_of_life_status}"
    }

async def updateConfidentialityLevel_handler(params):
    confidentiality_level = params["input"].get("confidentialityLevel")
    if not confidentiality_level:
        return {
            "result": False,
            "message": "Missing confidentialityLevel in input"
        }

    current = await exposed_thing.read_property("lifecycle")
    current["confidentialityLevel"] = confidentiality_level
    await exposed_thing.write_property("lifecycle", current)
    LOGGER.info("Updated confidentialityLevel: %s", confidentiality_level)
    exposed_thing.emit_event("confidentialityLevelUpdated", confidentiality_level)

    return {
        "result": True,
        "message": f"confidentialityLevel updated to {confidentiality_level}"
    }

# Helper functions for bridge communication
# check bridge health periodically
async def check_bridge_health():
    global bridge_healthy
    try:
        async with aiohttp.request("GET", BASE_URL + "/health") as response:
            if response.status == 200:
                health = await response.json()
                LOGGER.info("Bridge health: %s", health)
                if health.get("status") == "ok":
                    LOGGER.info("Bridge is healthy")
                    bridge_healthy = True
            else:
                LOGGER.error("Bridge health check failed with status: %d", response.status)
                bridge_healthy = False

    except aiohttp.ClientError as e:
        LOGGER.error("Bridge health check error: %s", e)
        bridge_healthy = False

# actual function to send property updates to the bridge
async def send_request_to_bridge(property_name, value):
    LOGGER.info("Preparing to send update to bridge for property: %s", property_name)
    part_number = registered_values_init.get("partNumber")  # Use the initial part number for bridge update

    headers = {
        "Content-Type": "application/json",
        "accept": "application/json"
    }
    payload = {
        "product_id": f"urn:ngsi-ld:Product:{part_number}",
        "property": property_name,
        "data": value,
        "timestamp": time.time()
    }

    if bridge_healthy:
        try:
            async with aiohttp.request("POST", BASE_URL + "/update/property", json=payload, headers=headers) as response:
                LOGGER.info("Bridge [%d]: %s", response.status, await response.text())
                return response.status
        except aiohttp.ClientError as e:
            LOGGER.error("Bridge update failed: %s", e)
            return None

async def publish_to_topic(property_name, property_value):
    if producer is None:
        LOGGER.error("Kafka producer not available; skipping publish to '%s'", KAFKA_TOPIC)
        return
    part_number = registered_values_init.get("partNumber")  # Use the initial part number for Kafka message
    future = producer.send(KAFKA_TOPIC, {
        "product_id": f"urn:ngsi-ld:Product:{part_number}",
        "property": property_name,
        "data": property_value,
        'timestamp': time.time()
    })
    future.add_errback(on_send_error)

# Property change handlers - these can be used to trigger events or communicate with DPP when properties are updated
def lifecycle_on_next(data):
    LOGGER.info("lifecycle changed, partial write was: %s", data.data.value)
    asyncio.create_task(publish_full_lifecycle())

async def publish_full_lifecycle():
    lifecycle = await exposed_thing.read_property("lifecycle")
    asyncio.create_task(publish_to_topic("lifecycle", lifecycle))
    asyncio.create_task(send_request_to_bridge("lifecycle", lifecycle))