from pydantic import BaseModel

from app.models.connection import ConnectionRead, EntityRead


class GraphRead(BaseModel):
    nodes: list[EntityRead]
    edges: list[ConnectionRead]
