"""GitHub repo event processor that maintains daily activity logs."""

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Self, Optional

from claude_code_sdk import ClaudeSDKClient, ClaudeCodeOptions
from prefect import flow, task
from prefect.events import DeploymentEventTrigger
from prefect.logging import get_run_logger
from pydantic import BaseModel, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Settings for the GitHub activity tracker."""

    model_config = SettingsConfigDict(env_prefix="ON_REPO_EVENT_", env_file=".env")

    anthropic_api_key: str
    logs_dir: Path = Path("daily_logs")
    repo_pattern: str = "prefecthq/prefect*"
    
    # Event types to track (comma-separated in env var)
    tracked_events: str = "opened,closed,merged,labeled,synchronize,review_requested,created"

    @model_validator(mode="after")
    def validate_logs_dir(self) -> Self:
        """Validate the logs directory."""
        if not self.logs_dir.exists():
            self.logs_dir.mkdir(exist_ok=True)
        return self


settings = Settings()


class GitHubWebhookEvent(BaseModel):
    """GitHub webhook event payload."""
    body: str  # The actual GitHub event JSON
    method: str
    headers: dict[str, str]
    raw_body: Optional[str] = None


class EventProcessor:
    """Handles GitHub events and maintains daily markdown logs."""

    def __init__(self):
        # Set the API key in environment for the SDK
        import os
        os.environ["ANTHROPIC_API_KEY"] = settings.anthropic_api_key
        
        self.claude_options = ClaudeCodeOptions(
            system_prompt=(
                "You are a GitHub activity curator. Your job is to maintain "
                "a daily markdown file that documents repository activity. "
                "You should intelligently update the file based on new events, "
                "organizing and summarizing information in a clear, readable format. "
                "Group related events, highlight important changes, and maintain "
                "a coherent narrative of the day's activity. Be concise."
            ),
            allowed_tools=["Read", "Write", "Edit", "MultiEdit"],
            cwd=".",  # Use current directory, not the logs_dir
        )

    def get_today_file(self) -> Path:
        """Get the path for today's markdown file."""
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        return settings.logs_dir / f"{today}.md"

    def get_yesterday_file(self) -> Path:
        """Get the path for yesterday's markdown file."""
        from datetime import timedelta

        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime(
            "%Y-%m-%d"
        )
        return settings.logs_dir / f"{yesterday}.md"

    async def process_webhook(self, webhook: GitHubWebhookEvent) -> None:
        """Process a single GitHub event and update the daily log."""
        logger = get_run_logger()
        
        # Extract GitHub event type from headers
        event_type = webhook.headers.get("x-github-event", "unknown")
        logger.info(f"GitHub event type: {event_type}")
        
        # Parse the GitHub payload
        try:
            github_payload = json.loads(webhook.body)
        except json.JSONDecodeError:
            logger.error(f"Failed to parse GitHub payload")
            return
        
        # Get the action from the payload
        action = github_payload.get("action", event_type)
        logger.info(f"GitHub action: {action}")
        
        if not self._should_track_event(action, github_payload):
            logger.warning(f"Skipping event: {event_type} (action: {action})")
            return
        
        logger.info(f"Processing event: {event_type} - {action}")
        
        today_file = self.get_today_file()

        # Check if we've rolled over to a new day
        if not today_file.exists():
            await self._start_new_day(today_file)

        # Use Claude to intelligently update the markdown file
        async with ClaudeSDKClient(options=self.claude_options) as client:
            # Format the GitHub event for Claude
            formatted_event = {
                "event_type": event_type,
                "action": action,
                "github_payload": github_payload
            }
            event_json = json.dumps(formatted_event, indent=2)

            prompt = f"""
            A new GitHub event has occurred. Please update the daily activity log at {today_file}.
            
            Event details:
            ```json
            {event_json}
            ```
            
            Instructions:
            1. Read the existing markdown file
            2. Analyze the new event and determine its significance
            3. Update the file appropriately:
               - Add the event to the relevant section (issues, PRs, releases, etc.)
               - If this updates an existing item (like a PR getting merged), update that item
               - Maintain chronological order within sections
               - Use clear, concise language
               - Include relevant links and mentions
               - Group related events together
            4. Ensure the file remains well-organized and readable
            
            The file should have sections like:
            - Summary (brief overview of the day)
            - Pull Requests
            - Issues  
            - Releases
            - Commits (only notable ones)
            - Other Activity
            
            Keep the tone professional but friendly. Focus on what matters to developers.
            """

            await client.query(prompt)
            # Stream and log the response
            async for message in client.receive_response():
                if content := getattr(message, "content", None):
                    for block in content:
                        if text := getattr(block, "text", None):
                            logger.debug(text)
            logger.info(f"Updated daily log: {today_file} for {event_type}: {action}")

    async def _start_new_day(self, today_file: Path) -> None:
        """Initialize a new daily log file."""
        logger = get_run_logger()
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        yesterday_file = self.get_yesterday_file()

        async with ClaudeSDKClient(options=self.claude_options) as client:
            prompt = f"""
            Start a new daily activity log for {today}.
            
            Create a new markdown file at {today_file} with:
            1. A header with the date
            2. An empty summary section (to be filled as events come in)
            3. Empty sections for different event types
            
            If yesterday's file exists at {yesterday_file}, read it and:
            - Note any ongoing items (open PRs, issues) that might continue today
            - Add a link to yesterday's log
            
            Use this template structure:
            # Repository Activity - {today}
            
            ## Summary
            _Activity summary will be updated throughout the day_
            
            ## Pull Requests
            
            ## Issues
            
            ## Releases
            
            ## Notable Commits
            
            ## Other Activity
            
            ---
            _Previous day: [link if exists]_
            """

            await client.query(prompt)
            # Stream and log the response
            async for message in client.receive_response():
                if content := getattr(message, "content", None):
                    for block in content:
                        if text := getattr(block, "text", None):
                            logger.debug(text)
            logger.info(f"Started new daily log for {today}")
    
    def _should_track_event(self, action: str | None, payload: dict[str, Any]) -> bool:
        """Determine if we should track this event."""
        if not action:
            return False
        
        # Get tracked event types from settings
        tracked_types = [t.strip().lower() for t in settings.tracked_events.split(",")]
        
        # Check if this action is tracked
        if action.lower() not in tracked_types:
            return False
        
        # Could add more filters here (e.g., filter out bot accounts)
        
        return True


@task(
    tags=["github-event"],
    task_run_name=lambda parameters: f"process-{parameters.get('webhook').headers.get('x-github-event', 'unknown')}"
)
async def process_github_event(webhook: GitHubWebhookEvent) -> None:
    """Process a single GitHub webhook event."""
    from prefect.concurrency.asyncio import concurrency
    
    # Use a concurrency limit to prevent race conditions on file operations
    async with concurrency(names="github-activity-tracker", occupy=1):
        processor = EventProcessor()
        await processor.process_webhook(webhook)


@flow(
    name="github-activity-tracker",
    description="Tracks GitHub repository activity and maintains daily logs",
)
async def track_repo_activity(event: GitHubWebhookEvent) -> None:
    """Main flow that processes GitHub events."""
    logger = get_run_logger()
    logger.info(f"Processing GitHub event: {event.headers.get('x-github-event')}")
    await process_github_event(event)


if __name__ == "__main__":
    trigger = DeploymentEventTrigger(
        expect={settings.repo_pattern},
        parameters={
            "event": {
                "__prefect_kind": "json",
                "value": {
                    "__prefect_kind": "jinja",
                    "template": "{{ event.payload | tojson }}",
                },
            }
        },
    )

    track_repo_activity.serve(
        name="github-activity-tracker",
        triggers=[trigger],
        webserver=False,
    )
