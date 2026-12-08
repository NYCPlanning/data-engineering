import os
from multiprocessing import Pool, cpu_count

from sqlalchemy import create_engine

engine = create_engine(os.environ["BUILD_ENGINE"])
