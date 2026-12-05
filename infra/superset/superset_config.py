import os

import pymysql

pymysql.install_as_MySQLdb()
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
