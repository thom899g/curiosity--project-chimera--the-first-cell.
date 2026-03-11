"""
Scout Agent: Intelligent Data Acquisition
Purpose: Finds and extracts data with legal/ethical awareness
"""
import asyncio
import hashlib
import json
import logging
from datetime import datetime
from typing import Dict, List, Optional, Tuple
import time

import firebase_admin
from firebase_admin import firestore
import pandas as pd
import numpy as np
import requests
from playwright.async_api import async_playwright

from ..config import config

logger = logging.getLogger(__name__)

class ScoutAgent:
    """Ethical data acquisition agent with legal compliance"""
    
    def __init__(self, db: firestore.Client):
        self.db = db
        self.targets_ref = db.collection(config.firestore.collections["targets"])
        self.observations_ref = db.collection(config.firestore.collections["raw_observations"])
        self.health_ref = db.collection(config.firestore.collections["agent_health"])
        self.session = requests.Session()
        self.proxy_rotation_index = 0
        self.circuit_breaker = False
        self.failure_count = 0
        self.max_failures = 10
        
        # Configure session headers for ethical scraping
        self.session.headers.update({
            "User-Agent": "ProjectChimera/1.0 (+https://chimera.eco; contact@chimera.eco)",
            "Accept": "application/json",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate",
            "Connection": "keep-alive"
        })
    
    async def initialize(self) -> bool:
        """Initialize agent and load approved targets"""
        try:
            # Check system health
            health_doc = self.health_ref.document("scout").get()
            if health_doc.exists and health_doc.to_dict().get("disabled", False):
                logger.warning("Scout agent is disabled in health monitor")
                return False
            
            # Load approved targets
            targets = self.targets_ref.where("approved", "==", True).where("active", "==", True).stream()
            self.approved_targets = [target.to_dict() for target in targets]
            
            if not self.approved_targets:
                logger.error("No approved targets found")
                await self._send_alert("No approved data sources configured")
                return False
            
            logger.info(f"Loaded {len(self.approved_targets)} approved targets")
            return True
            
        except Exception as e:
            logger.error(f"Failed to initialize scout agent: {e}")
            await self._send_alert(f"Scout initialization failed: {e}")
            return False
    
    async def execute_cycle(self) -> Dict:
        """Execute one complete data acquisition cycle"""
        if self.circuit_breaker:
            logger.warning("Circuit breaker active - skipping cycle")
            return {"status": "circuit_breaker", "observations": 0}
        
        cycle_start = datetime.utcnow()
        results = {
            "cycle_id": cycle_start.isoformat(),
            "targets_processed": 0,
            "observations_collected": 0,
            "errors": [],
            "legal_flags": []
        }
        
        try:
            for target in self.approved_targets:
                if self.circuit_breaker:
                    break
                    
                target_results = await self._process_target(target)
                results["targets_processed"] += 1
                results["observations_collected"] += target_results.get("observations", 0)
                
                if target_results.get("error"):
                    results["errors"].append(target_results["error"])
                    self.failure_count += 1
                
                if target_results.get("legal_flag"):
                    results["legal_flags"].append(target_results["legal_flag"])
            
            # Update health metrics
            await self._update_health_metrics(results)
            
            # Check if circuit breaker should trigger
            if self.failure_count >= self.max_failures:
                self.circuit_breaker = True
                await self._send_alert(f"Circuit breaker triggered after {self.failure_count} failures")
            
            logger.info(f"Cycle completed: {results['observations_collected']} observations")
            return results
            
        except Exception as e:
            logger.error(f"Cycle execution failed: {e}")
            await self._send_alert(f"Scout cycle failed: {e}")
            return {"status": "error", "error": str(e)}
    
    async def _process_target(self, target: Dict) -> Dict:
        """Process a single data source target"""
        result = {"observations": 0, "legal_flag": None}
        
        try:
            # Check robots.txt compliance
            if not await self._check_robots_txt(target["url"]):
                result["legal_flag"] = f"Robots.txt violation for {target['url']}"
                return result
            
            # Respect rate limits
            await self._respect_rate_limit(target)
            
            # Choose acquisition method
            if target.get("method") == "api":
                data = await self._acquire_via_api(target)
            elif target.get("method") == "scrape":
                data = await self._acquire_via_scraping(target)
            else:
                logger.warning(f"Unknown method for target: {target.get('method')}")
                return result
            
            if data:
                # Validate data integrity
                if not self._validate_data_integrity(data, target):
                    result["error"] = "Data integrity validation failed"
                    return result
                
                # Store observation
                observation_id = await self._store_observation(data, target)
                if observation_id:
                    result["observations"] = 1
                    logger.debug(f"Stored observation {observation_id} from {target['name']}")
        
        except Exception as e:
            result["error"] = str(e)
            logger.error(f"Target processing failed for {target['name']}: {e}")
        
        return result
    
    async def _acquire_via_api(self, target: Dict) -> Optional[Dict]:
        """Acquire data via REST API"""
        try:
            # Use rotating proxies for API calls
            proxy = self._get_next_proxy()
            if proxy:
                self.session.proxies.update(proxy)
            
            response = self.session.get(
                target["url"],
                timeout=30,
                headers=target.get("headers", {})
            )
            
            response.raise_for_status()
            
            # Parse response based on content type
            content_type = response.headers.get("content-type", "")
            if "application/json" in content_type:
                return response.json()
            else:
                # Try to parse as JSON anyway, fallback to text
                try:
                    return response.json()
                except:
                    return {"raw_data": response.text}
                    
        except requests.RequestException as e:
            logger.error(f"API request failed for {target['name']}: {e}")
            return None
    
    async def _acquire_via_scraping(self, target: Dict) -> Optional[Dict]:
        """Acquire data via headless browser (with ethical delays)"""
        async with async_playwright() as p:
            browser = await p.chromium.launch(
                headless=True,
                args=['--no-sandbox', '--disable-setuid-sandbox']
            )
            
            context = await browser.new_context(
                user_agent="Mozilla/5.0 (Windows NT 10.