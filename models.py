from sqlalchemy import Column, String, Text, DateTime, Integer
from database import Base
import uuid

class ArticleModel(Base):
    __tablename__ = "articles"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    job_id = Column(String, index=True, nullable=False)
    title = Column(String(500), nullable=False)
    link = Column(Text, nullable=False)
    published = Column(String(100))
    author = Column(String(200))
    summary = Column(Text)