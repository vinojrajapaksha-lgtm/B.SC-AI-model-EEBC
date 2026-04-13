"""
Base Agent Framework for Base44 EEBC Compliance System
======================================================

This module provides the foundation for a multi-agent architecture where each agent
specializes in a specific compliance task.

Architecture:
- BaseAgent: Abstract base class for all agents
- Specialized agents inherit from BaseAgent
- AgentCoordinator: Orchestrates agent communication and workflow
- Each agent maintains its own state and responsibilities
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field, asdict
from typing import Any, Dict, List, Optional, Set
from datetime import datetime
import asyncio
from enum import Enum
import logging
import json

logger = logging.getLogger(__name__)


class AgentStatus(Enum):
    """Agent lifecycle states"""
    IDLE = "idle"
    PROCESSING = "processing"
    SUCCESS = "success"
    ERROR = "error"
    WAITING = "waiting"


@dataclass
class AgentMessage:
    """Message passed between agents"""
    sender_id: str
    recipient_id: str
    message_type: str
    payload: Dict[str, Any]
    timestamp: datetime = field(default_factory=datetime.utcnow)
    reply_to: Optional[str] = None
    priority: int = 0  # 0=low, 5=high
    
    def to_dict(self) -> dict:
        """Convert to dictionary"""
        data = asdict(self)
        data['timestamp'] = self.timestamp.isoformat()
        return data


@dataclass
class AgentState:
    """Tracks agent operational state"""
    agent_id: str
    status: AgentStatus = AgentStatus.IDLE
    current_task: Optional[str] = None
    processed_items: int = 0
    error_count: int = 0
    last_error: Optional[str] = None
    started_at: datetime = field(default_factory=datetime.utcnow)
    last_update: datetime = field(default_factory=datetime.utcnow)
    
    def to_dict(self) -> dict:
        """Convert to dictionary"""
        data = asdict(self)
        data['status'] = self.status.value
        data['started_at'] = self.started_at.isoformat()
        data['last_update'] = self.last_update.isoformat()
        return data


@dataclass
class AgentCapability:
    """Describes what an agent can do"""
    name: str
    description: str
    input_schema: Dict[str, Any]
    output_schema: Dict[str, Any]
    required_inputs: List[str] = field(default_factory=list)


class BaseAgent(ABC):
    """
    Abstract base class for all agents in the multi-agent system.
    
    Each agent has:
    - A unique ID and type
    - Declared capabilities
    - Internal state tracking
    - Message queue for async communication
    - Error handling
    """
    
    def __init__(self, agent_id: str, agent_type: str, config: Optional[Dict] = None):
        """
        Initialize agent
        
        Args:
            agent_id: Unique identifier
            agent_type: Type of agent (e.g., 'embeddings', 'analyzer')
            config: Optional configuration dictionary
        """
        self.agent_id = agent_id
        self.agent_type = agent_type
        self.config = config or {}
        self.state = AgentState(agent_id=agent_id)
        self.message_queue: asyncio.Queue = asyncio.Queue()
        self.inbox: List[AgentMessage] = []
        self.dependencies: Set[str] = set()  # IDs of agents this depends on
        self.provides_to: Set[str] = set()   # IDs of agents that depend on this
        self._capabilities: List[AgentCapability] = []
        
        logger.info(f"Agent {agent_id} ({agent_type}) initialized")
    
    @property
    def capabilities(self) -> List[AgentCapability]:
        """Get agent capabilities"""
        return self._capabilities
    
    def declare_capability(self, capability: AgentCapability) -> None:
        """Declare a capability"""
        self._capabilities.append(capability)
        logger.debug(f"Agent {self.agent_id} declared capability: {capability.name}")
    
    def register_dependency(self, agent_id: str) -> None:
        """Register dependency on another agent"""
        self.dependencies.add(agent_id)
    
    def is_ready(self) -> bool:
        """Check if agent is ready to process"""
        return self.state.status in [AgentStatus.IDLE, AgentStatus.SUCCESS]
    
    async def send_message(self, recipient_id: str, message_type: str, 
                          payload: Dict[str, Any], priority: int = 0) -> None:
        """Send message to another agent through coordinator"""
        msg = AgentMessage(
            sender_id=self.agent_id,
            recipient_id=recipient_id,
            message_type=message_type,
            payload=payload,
            priority=priority
        )
        await self.message_queue.put(msg)
    
    async def receive_message(self, msg: AgentMessage) -> None:
        """Receive message from another agent"""
        self.inbox.append(msg)
        await self.handle_message(msg)
    
    async def handle_message(self, msg: AgentMessage) -> None:
        """
        Handle incoming message
        Override in subclasses for custom message handling
        """
        logger.debug(f"Agent {self.agent_id} received {msg.message_type} from {msg.sender_id}")
    
    @abstractmethod
    async def process(self, task: Dict[str, Any]) -> Dict[str, Any]:
        """
        Process a task
        
        Args:
            task: Task specification
            
        Returns:
            Task result
            
        Raises:
            Exception on processing error
        """
        pass
    
    async def execute(self, task: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute task with state management and error handling
        
        Args:
            task: Task to execute
            
        Returns:
            Execution result
        """
        try:
            self.state.status = AgentStatus.PROCESSING
            self.state.current_task = task.get('task_id', 'unknown')
            self.state.last_update = datetime.utcnow()
            
            logger.info(f"Agent {self.agent_id} processing task: {self.state.current_task}")
            
            result = await self.process(task)
            
            self.state.status = AgentStatus.SUCCESS
            self.state.processed_items += 1
            self.state.last_update = datetime.utcnow()
            
            return result
            
        except Exception as e:
            self.state.status = AgentStatus.ERROR
            self.state.error_count += 1
            self.state.last_error = str(e)
            self.state.last_update = datetime.utcnow()
            
            logger.error(f"Agent {self.agent_id} error: {e}", exc_info=True)
            
            raise
    
    def get_status(self) -> Dict[str, Any]:
        """Get current agent status"""
        return {
            'agent_id': self.agent_id,
            'agent_type': self.agent_type,
            'state': self.state.to_dict(),
            'capabilities': [asdict(c) for c in self._capabilities],
            'dependencies': list(self.dependencies),
            'message_queue_size': self.message_queue.qsize(),
            'inbox_size': len(self.inbox)
        }


class AgentCoordinator:
    """
    Orchestrates communication and workflow between multiple agents.
    
    Responsibilities:
    - Register agents
    - Route messages between agents
    - Manage task coordination
    - Track overall system state
    - Handle dependencies
    """
    
    def __init__(self):
        """Initialize coordinator"""
        self.agents: Dict[str, BaseAgent] = {}
        self.message_log: List[Dict] = []
        self.task_log: List[Dict] = []
        self._initialized = False
        
        logger.info("AgentCoordinator initialized")
    
    def register_agent(self, agent: BaseAgent) -> None:
        """Register an agent with the coordinator"""
        self.agents[agent.agent_id] = agent
        logger.info(f"Registered agent: {agent.agent_id} ({agent.agent_type})")
    
    def get_agent(self, agent_id: str) -> Optional[BaseAgent]:
        """Get agent by ID"""
        return self.agents.get(agent_id)
    
    def get_agent_by_type(self, agent_type: str) -> Optional[BaseAgent]:
        """Get first agent of given type"""
        for agent in self.agents.values():
            if agent.agent_type == agent_type:
                return agent
        return None
    
    def get_agents_by_type(self, agent_type: str) -> List[BaseAgent]:
        """Get all agents of given type"""
        return [agent for agent in self.agents.values() if agent.agent_type == agent_type]
    
    async def initialize(self) -> None:
        """Initialize all agents - prepare for operation"""
        if self._initialized:
            return
        
        logger.info("Initializing all agents...")
        
        for agent in self.agents.values():
            if hasattr(agent, 'initialize'):
                await agent.initialize()
        
        self._initialized = True
        logger.info(f"All {len(self.agents)} agents initialized")
    
    async def route_message(self, msg: AgentMessage) -> None:
        """Route message to recipient agent"""
        recipient = self.get_agent(msg.recipient_id)
        
        if recipient:
            await recipient.receive_message(msg)
            self.message_log.append(msg.to_dict())
        else:
            logger.warning(f"No recipient found for message: {msg.recipient_id}")
    
    async def execute_task(self, agent_id: str, task: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute task on specific agent
        
        Args:
            agent_id: Target agent ID
            task: Task specification
            
        Returns:
            Task result
        """
        agent = self.get_agent(agent_id)
        if not agent:
            raise ValueError(f"Agent not found: {agent_id}")
        
        # Check dependencies ready
        for dep_id in agent.dependencies:
            dep_agent = self.get_agent(dep_id)
            if not dep_agent or not dep_agent.is_ready():
                logger.warning(f"Dependency not ready: {dep_id}")
        
        # Add task ID if not present
        if 'task_id' not in task:
            task['task_id'] = f"{agent_id}_{len(self.task_log)}"
        
        # Execute task
        result = await agent.execute(task)
        
        # Log task
        self.task_log.append({
            'task_id': task['task_id'],
            'agent_id': agent_id,
            'timestamp': datetime.utcnow().isoformat(),
            'status': 'success'
        })
        
        return result
    
    async def execute_workflow(self, workflow: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Execute a workflow (sequence of agent tasks)
        
        Args:
            workflow: List of tasks [{agent_id, task}, ...]
            
        Returns:
            List of results
        """
        results = []
        
        for step in workflow:
            agent_id = step.get('agent_id')
            task = step.get('task', {})
            
            try:
                result = await self.execute_task(agent_id, task)
                results.append({
                    'agent_id': agent_id,
                    'status': 'success',
                    'result': result
                })
            except Exception as e:
                logger.error(f"Workflow step failed: {agent_id}")
                results.append({
                    'agent_id': agent_id,
                    'status': 'error',
                    'error': str(e)
                })
                # Continue with next step (can modify for fail-fast)
        
        return results
    
    def get_system_status(self) -> Dict[str, Any]:
        """Get overall system status"""
        return {
            'total_agents': len(self.agents),
            'total_messages': len(self.message_log),
            'total_tasks': len(self.task_log),
            'agents': {
                agent_id: agent.get_status()
                for agent_id, agent in self.agents.items()
            },
            'initialized': self._initialized
        }
    
    async def shutdown(self) -> None:
        """Shutdown coordinator and all agents"""
        logger.info("Shutting down AgentCoordinator...")
        
        # Cleanup can be added here
        
        logger.info("AgentCoordinator shutdown complete")


# Global coordinator instance
_coordinator: Optional[AgentCoordinator] = None


def get_coordinator() -> AgentCoordinator:
    """Get or create global coordinator"""
    global _coordinator
    if _coordinator is None:
        _coordinator = AgentCoordinator()
    return _coordinator


def set_coordinator(coordinator: AgentCoordinator) -> None:
    """Set global coordinator"""
    global _coordinator
    _coordinator = coordinator
