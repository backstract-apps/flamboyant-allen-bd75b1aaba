from pydantic import BaseModel,Field,field_validator

import datetime

import uuid

from typing import Any, Dict, List,Optional,Tuple,Union

import re

class MaysonPlatformAuth(BaseModel):
    email: str
    password: str
    is_verified: Optional[str]=None
    created_at: datetime.time


class ReadMaysonPlatformAuth(BaseModel):
    email: str
    password: str
    is_verified: Optional[str]=None
    created_at: datetime.time
    class Config:
        from_attributes = True


class MaysonPlatformAuthOtp(BaseModel):
    email: str
    otp: str
    validity: Optional[str]=None
    created_at: datetime.time


class ReadMaysonPlatformAuthOtp(BaseModel):
    email: str
    otp: str
    validity: Optional[str]=None
    created_at: datetime.time
    class Config:
        from_attributes = True


class Users(BaseModel):
    email: str
    password: str
    phone: str


class ReadUsers(BaseModel):
    email: str
    password: str
    phone: str
    class Config:
        from_attributes = True




class PostCache(BaseModel):
    cache1: str = Field(..., max_length=100)
    cache2: str = Field(..., max_length=100)

    class Config:
        from_attributes = True



class PostGetCache(BaseModel):
    cache1: str = Field(..., max_length=100)
    cach2: str = Field(..., max_length=100)

    class Config:
        from_attributes = True



class PostUpadate(BaseModel):
    cache1: str = Field(..., max_length=100)
    cache2: str = Field(..., max_length=100)

    class Config:
        from_attributes = True

