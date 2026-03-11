"""
Project Chimera Configuration
Centralized configuration management with environment-based settings
"""
import os
from dataclasses import dataclass
from typing import Optional
from google.cloud import secretmanager_v1 as secretmanager
import json
import logging

logger = logging.getLogger(__name__)

@dataclass
class FirestoreConfig:
    """Firestore database configuration"""
    project_id: str = "project-chimera-genesis"
    collections: dict = None
    
    def __post_init__(self):
        if self.collections is None:
            self.collections = {
                "targets": "approved_data_sources",
                "raw_observations": "raw_observations",
                "insights": "processed_insights",
                "proofs": "cryptographic_proofs",
                "listings": "marketplace_listings",
                "sales": "transaction_history",
                "market_conditions": "market_analysis",
                "treasury_reports": "financial_statements",
                "agent_health": "system_monitoring"
            }

@dataclass
class WalletConfig:
    """Non-custodial wallet configuration"""
    hd_seed_path: str = "projects/project-chimera-genesis/secrets/chimera-seed/versions/latest"
    network: str = "sepolia"  # Testnet for development
    min_treasury_replication: float = 10.0  # ETH required for self-replication
    multisig_threshold_eth: float = 1.0  # Transactions > 1 ETH require multisig

@dataclass
class MarketplaceConfig:
    """Decentralized marketplace configuration"""
    platform: str = "space_and_time"  # Primary marketplace
    fallback_platforms: list = None
    min_confidence_score: float = 70.0
    initial_price_eth: float = 0.01
    
    def __post_init__(self):
        if self.fallback_platforms is None:
            self.fallback_platforms = ["the_graph", "ocean_protocol"]

@dataclass
class AgentConfig:
    """Individual agent performance tuning"""
    scout_interval_minutes: int = 15
    analyst_batch_size: int = 100
    notary_isolated_env: bool = True
    merchant_price_update_hours: int = 6
    treasury_check_interval_hours: int = 1
    sentinel_alert_threshold: float = 0.8  # 80% failure rate triggers alert

class Config:
    """Central configuration manager with secret integration"""
    
    def __init__(self, environment: str = "development"):
        self.environment = environment
        self.firestore = FirestoreConfig()
        self.wallet = WalletConfig()
        self.marketplace = MarketplaceConfig()
        self.agent = AgentConfig()
        
        # Service endpoints (would be environment-specific)
        self.api_endpoints = {
            "defillama": "https://api.llama.fi",
            "scam_database": "https://api.scam-alert.xyz/v1",
            "proxy_service": os.getenv("PROXY_SERVICE_URL", "https://proxy.brightdata.com"),
            "telegram_bot": f"https://api.telegram.org/bot{os.getenv('TELEGRAM_BOT_TOKEN', '')}"
        }
        
        # Initialize secrets client
        self.secret_client = None
        if os.getenv("GOOGLE_APPLICATION_CREDENTIALS"):
            try:
                self.secret_client = secretmanager.SecretManagerServiceClient()
            except Exception as e:
                logger.warning(f"Failed to initialize Secret Manager: {e}")
    
    def get_secret(self, secret_name: str) -> Optional[str]:
        """Retrieve secret from Google Cloud Secret Manager"""
        if not self.secret_client:
            logger.warning("Secret Manager not initialized, using environment variable")
            return os.getenv(secret_name.upper())
        
        try:
            request = secretmanager.AccessSecretVersionRequest(
                name=f"projects/{self.firestore.project_id}/secrets/{secret_name}/versions/latest"
            )
            response = self.secret_client.access_secret_version(request=request)
            return response.payload.data.decode("UTF-8")
        except Exception as e:
            logger.error(f"Failed to retrieve secret {secret_name}: {e}")
            return None
    
    def validate(self) -> bool:
        """Validate configuration before system startup"""
        required_env_vars = [
            "GOOGLE_APPLICATION_CREDENTIALS",
            "FIREBASE_PROJECT_ID",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_CHAT_ID"
        ]
        
        missing = [var for var in required_env_vars if not os.getenv(var)]
        if missing:
            logger.error(f"Missing required environment variables: {missing}")
            return False
        
        # Validate numeric ranges
        if self.marketplace.min_confidence_score < 0 or self.marketplace.min_confidence_score > 100:
            logger.error("Confidence score must be between 0-100")
            return False
        
        if self.agent.sentinel_alert_threshold < 0 or self.agent.sentinel_alert_threshold > 1:
            logger.error("Alert threshold must be between 0-1")
            return False
        
        logger.info("Configuration validation passed")
        return True

# Global configuration instance
config = Config(os.getenv("ENVIRONMENT", "development"))