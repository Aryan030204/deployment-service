from shared.utils.logger import get_logger
from scripts import tenant_cleanup

logger = get_logger("deployment-service.delete-tenant")


def delete_tenant_logic(brand_id: int):
    """Tear down a tenant: MySQL first (authoritative), then Mongo (best effort).

    Returns (success, message). Mongo failures are logged but do not fail the call.
    """
    logger.info(f"Starting deletion for brand ID: {brand_id}")

    try:
        brand = tenant_cleanup.get_master_brand(brand_id)
    except Exception as e:
        logger.error(f"Failed to connect to MySQL: {e}")
        return False, f"MySQL Connection Error: {e}"

    if not brand:
        logger.warning(f"Brand ID {brand_id} not found in master.brands")
        return False, f"Brand ID {brand_id} not found."

    brand_name = brand["name"]
    db_name = brand["db_name"]
    logger.info(f"Found brand: {brand_name}, DB: {db_name}")

    try:
        try:
            tenant_cleanup.drop_database(db_name)
        except Exception as e:
            logger.error(f"Error dropping database {db_name}: {e}")
        tenant_cleanup.delete_master_brand(brand_id)
        logger.info(f"MySQL deletion completed for {brand_name}")
    except Exception as e:
        logger.error(f"Error during deletion: {e}")
        return False, str(e)

    for label, fn in (
        ("tenants", lambda: tenant_cleanup.delete_tenant_docs(brand_id, db_name, brand_name, strict=False)),
        ("pipelinecreds", lambda: tenant_cleanup.delete_pipelinecreds_docs(brand_id, db_name, brand_name, strict=False)),
        ("pagespeed", lambda: tenant_cleanup.delete_pagespeed_brand(brand_name)),
    ):
        try:
            fn()
        except Exception as e:
            logger.error(f"Error deleting {label} from MongoDB: {e}")

    logger.info(f"Deletion successful for brand ID: {brand_id}")
    return True, "Success"
