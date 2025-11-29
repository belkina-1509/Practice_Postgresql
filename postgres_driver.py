"""
Драйвер для работы с базой данных PostgreSQL
Требуется установка: pip install psycopg2-binary python-dotenv

Параметры подключения загружаются из файла .env

Пример использования:
    from postgres_driver import PostgreSQLDriver
    
    with PostgreSQLDriver() as db:
        # Create
        user_id = db.insert('users', {'name': 'John', 'email': 'john@example.com'})
        
        # Read
        user = db.select_one('users', {'id': user_id})
        all_users = db.select_all('users')
        
        # Update
        db.update('users', {'name': 'Jane'}, {'id': user_id})
        
        # Delete
        db.delete('users', {'id': user_id})
"""

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
from psycopg2.extras import RealDictCursor, execute_values
import os
from typing import Optional, Dict, Any, List, Tuple, Union
from dotenv import load_dotenv

# Загрузка переменных окружения из файла .env
# Пробуем загрузить с правильной кодировкой
try:
    # python-dotenv >= 0.19.0 поддерживает encoding
    load_dotenv(encoding='utf-8')
except TypeError:
    # Старые версии не поддерживают encoding
    load_dotenv()
except Exception:
    # В случае других ошибок пробуем без encoding
    load_dotenv()


class PostgreSQLDriver:
    """
    Драйвер для работы с базой данных PostgreSQL
    Поддерживает CRUD-операции и управление транзакциями
    """
    
    def __init__(self, 
                 host: Optional[str] = None,
                 port: Optional[int] = None,
                 database: Optional[str] = None,
                 user: Optional[str] = None,
                 password: Optional[str] = None,
                 auto_connect: bool = True):
        """
        Инициализация параметров подключения
        
        Если параметры не указаны, они загружаются из файла .env или переменных окружения.
        Приоритет: переданные параметры > переменные окружения > значения по умолчанию
        
        Args:
            host: Адрес сервера PostgreSQL (по умолчанию из PG_HOST или "localhost")
            port: Порт сервера (по умолчанию из PG_PORT или 5432)
            database: Имя базы данных (по умолчанию из PG_DATABASE или "postgres")
            user: Имя пользователя (по умолчанию из PG_USER или "postgres")
            password: Пароль пользователя (по умолчанию из PG_PASSWORD или "")
            auto_connect: Автоматически подключаться при создании объекта (по умолчанию True)
        """
        # Получение параметров с правильной обработкой кодировки
        def safe_getenv(key: str, default: str = "") -> str:
            """Безопасное получение переменной окружения с обработкой кодировки"""
            value = os.getenv(key, default)
            if isinstance(value, bytes):
                try:
                    return value.decode('utf-8')
                except UnicodeDecodeError:
                    # Если не удалось декодировать как UTF-8, пробуем другие кодировки
                    try:
                        return value.decode('cp1251')  # Windows-1251 для кириллицы
                    except UnicodeDecodeError:
                        return value.decode('latin-1', errors='ignore')
            return str(value) if value else default
        
        self.host = host or safe_getenv("PG_HOST", "localhost")
        self.port = port or int(safe_getenv("PG_PORT", "5432"))
        self.database = database or safe_getenv("PG_DATABASE", "postgres")
        self.user = user or safe_getenv("PG_USER", "postgres")
        self.password = password or safe_getenv("PG_PASSWORD", "")
        self.connection: Optional[psycopg2.extensions.connection] = None
        self.cursor: Optional[psycopg2.extensions.cursor] = None
        self.dict_cursor: Optional[psycopg2.extras.RealDictCursor] = None
        
        if auto_connect:
            self.connect()
    
    def connect(self) -> bool:
        """
        Установка подключения к базе данных
        
        Returns:
            True если подключение успешно, False в противном случае
        """
        try:
            # Убеждаемся, что все параметры - строки в правильной кодировке
            def ensure_str(value, param_name=""):
                """Преобразование значения в строку UTF-8 с обработкой ошибок"""
                if value is None:
                    return ""
                
                # Если уже строка, возвращаем как есть
                if isinstance(value, str):
                    return value
                
                # Если bytes, пробуем декодировать
                if isinstance(value, bytes):
                    # Пробуем разные кодировки
                    encodings = ['utf-8', 'cp1251', 'latin-1', 'cp866']
                    for encoding in encodings:
                        try:
                            decoded = value.decode(encoding)
                            # Проверяем, что результат валидный
                            decoded.encode('utf-8')
                            return decoded
                        except (UnicodeDecodeError, UnicodeEncodeError):
                            continue
                    # Если ничего не помогло, используем errors='ignore'
                    return value.decode('utf-8', errors='ignore')
                
                # Для других типов просто преобразуем в строку
                try:
                    return str(value)
                except Exception:
                    return ""
            
            # Преобразуем все параметры в строки с обработкой ошибок
            try:
                host_str = ensure_str(self.host, "host")
                database_str = ensure_str(self.database, "database")
                user_str = ensure_str(self.user, "user")
                password_str = ensure_str(self.password, "password")
            except Exception as e:
                raise ConnectionError(f"Ошибка обработки параметров подключения: {e}. Проверьте файл .env")
            
            # Пробуем подключиться через отдельные параметры
            # Используем urllib.parse.quote для безопасной передачи пароля
            try:
                from urllib.parse import quote
                # Экранируем пароль для безопасности
                password_encoded = quote(password_str, safe='')
                
                self.connection = psycopg2.connect(
                    host=host_str,
                    port=self.port,
                    database=database_str,
                    user=user_str,
                    password=password_str  # Используем оригинальный пароль, psycopg2 сам обработает
                )
            except (UnicodeDecodeError, UnicodeEncodeError) as e:
                # Если не получилось из-за кодировки, пробуем альтернативный способ
                raise ConnectionError(
                    f"Ошибка кодировки при подключении: {e}. "
                    f"Проверьте кодировку параметров в .env файле (должна быть UTF-8). "
                    f"Запустите: python fix_encoding.py для диагностики проблемы."
                )
            except Exception as connect_error:
                # Если это не ошибка кодировки, пробуем через DSN строку как fallback
                if isinstance(connect_error, (UnicodeDecodeError, UnicodeEncodeError)):
                    raise
                # Для других ошибок пробуем DSN
                try:
                    dsn = f"host={host_str} port={self.port} dbname={database_str} user={user_str} password={password_str}"
                    self.connection = psycopg2.connect(dsn)
                except Exception:
                    # Если и DSN не помог, возвращаем оригинальную ошибку
                    raise connect_error
            
            # Устанавливаем autocommit = True по умолчанию
            self.connection.autocommit = True
            self.cursor = self.connection.cursor()
            self.dict_cursor = self.connection.cursor(cursor_factory=RealDictCursor)
            return True
        except UnicodeDecodeError as e:
            raise ConnectionError(
                f"Ошибка кодировки при подключении: {e}. "
                f"Проверьте кодировку параметров в .env файле (должна быть UTF-8). "
                f"Попробуйте пересоздать .env файл и использовать только ASCII символы в пароле."
            )
        except psycopg2.Error as e:
            raise ConnectionError(f"Ошибка подключения к базе данных: {e}")
    
    def _ensure_connected(self):
        """Проверка наличия активного подключения"""
        if not self.connection or not self.cursor:
            raise ConnectionError("Нет активного подключения. Вызовите метод connect() сначала.")
    
    def execute_query(self, query: str, params: Optional[Union[tuple, dict]] = None, 
                     fetch: bool = True, as_dict: bool = False) -> Optional[Union[List, Any]]:
        """
        Выполнение SQL запроса
        
        Args:
            query: SQL запрос
            params: Параметры для запроса (tuple или dict)
            fetch: Получать ли результат (для SELECT)
            as_dict: Возвращать результат как словарь (требует RealDictCursor)
        
        Returns:
            Результат запроса или None
        """
        self._ensure_connected()
        
        cursor = self.dict_cursor if as_dict else self.cursor
        
        try:
            if params:
                cursor.execute(query, params)
            else:
                cursor.execute(query)
            
            if fetch and cursor.description:
                return cursor.fetchall() if not as_dict else [dict(row) for row in cursor.fetchall()]
            elif not fetch:
                self.connection.commit()
                return cursor.rowcount
            return None
        except psycopg2.Error as e:
            self.connection.rollback()
            raise RuntimeError(f"Ошибка выполнения запроса: {e}")
    
    # ==================== CREATE методы ====================
    
    def insert(self, table: str, data: Dict[str, Any], returning: Optional[str] = "id") -> Optional[Any]:
        """
        Вставка одной записи в таблицу
        
        Args:
            table: Имя таблицы
            data: Словарь с данными для вставки {column: value}
            returning: Колонка для возврата (например, "id"). Если None, ничего не возвращается
        
        Returns:
            Значение возвращаемой колонки или None
        """
        self._ensure_connected()
        
        if not data:
            raise ValueError("Данные для вставки не могут быть пустыми")
        
        columns = list(data.keys())
        values = list(data.values())
        placeholders = ', '.join(['%s'] * len(values))
        
        query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})"
        if returning:
            query += f" RETURNING {returning}"
        
        try:
            self.cursor.execute(query, values)
            self.connection.commit()
            
            if returning:
                result = self.cursor.fetchone()
                return result[0] if result else None
            return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            raise RuntimeError(f"Ошибка вставки данных: {e}")
    
    def insert_many(self, table: str, data_list: List[Dict[str, Any]], 
                   returning: Optional[str] = None) -> Optional[List[Any]]:
        """
        Массовая вставка записей в таблицу
        
        Args:
            table: Имя таблицы
            data_list: Список словарей с данными для вставки
            returning: Колонка для возврата. Если None, возвращается количество вставленных строк
        
        Returns:
            Список значений возвращаемой колонки или количество вставленных строк
        """
        self._ensure_connected()
        
        if not data_list:
            raise ValueError("Список данных для вставки не может быть пустым")
        
        # Получаем колонки из первого элемента
        columns = list(data_list[0].keys())
        values = [[row.get(col) for col in columns] for row in data_list]
        
        query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s"
        if returning:
            query += f" RETURNING {returning}"
        
        try:
            if returning:
                # Для RETURNING нужно выполнять по одной записи или использовать другой подход
                results = []
                for data in data_list:
                    result = self.insert(table, data, returning)
                    if result:
                        results.append(result)
                return results
            else:
                execute_values(self.cursor, query, values)
                self.connection.commit()
                return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            raise RuntimeError(f"Ошибка массовой вставки данных: {e}")
    
    # ==================== READ методы ====================
    
    def select(self, table: str, where: Optional[Dict[str, Any]] = None,
              columns: Optional[List[str]] = None, order_by: Optional[str] = None,
              limit: Optional[int] = None, as_dict: bool = True) -> List[Dict[str, Any]]:
        """
        Выборка записей из таблицы
        
        Args:
            table: Имя таблицы
            where: Условия WHERE в виде словаря {column: value}
            columns: Список колонок для выборки (по умолчанию все)
            order_by: Сортировка (например, "id DESC")
            limit: Ограничение количества записей
            as_dict: Возвращать результат как словарь
        
        Returns:
            Список записей (словарей или кортежей)
        """
        self._ensure_connected()
        
        cols = ', '.join(columns) if columns else '*'
        query = f"SELECT {cols} FROM {table}"
        params = []
        
        if where:
            conditions = []
            for key, value in where.items():
                conditions.append(f"{key} = %s")
                params.append(value)
            query += " WHERE " + " AND ".join(conditions)
        
        if order_by:
            query += f" ORDER BY {order_by}"
        
        if limit:
            query += f" LIMIT {limit}"
        
        try:
            cursor = self.dict_cursor if as_dict else self.cursor
            cursor.execute(query, tuple(params) if params else None)
            results = cursor.fetchall()
            
            if as_dict:
                return [dict(row) for row in results]
            return results
        except psycopg2.Error as e:
            raise RuntimeError(f"Ошибка выборки данных: {e}")
    
    def select_one(self, table: str, where: Optional[Dict[str, Any]] = None,
                   columns: Optional[List[str]] = None, as_dict: bool = True) -> Optional[Dict[str, Any]]:
        """
        Выборка одной записи из таблицы
        
        Args:
            table: Имя таблицы
            where: Условия WHERE в виде словаря {column: value}
            columns: Список колонок для выборки (по умолчанию все)
            as_dict: Возвращать результат как словарь
        
        Returns:
            Одна запись (словарь или кортеж) или None
        """
        results = self.select(table, where, columns, limit=1, as_dict=as_dict)
        return results[0] if results else None
    
    def select_by_id(self, table: str, record_id: Any, id_column: str = "id",
                     columns: Optional[List[str]] = None, as_dict: bool = True) -> Optional[Dict[str, Any]]:
        """
        Выборка записи по ID
        
        Args:
            table: Имя таблицы
            record_id: Значение ID
            id_column: Имя колонки с ID (по умолчанию "id")
            columns: Список колонок для выборки (по умолчанию все)
            as_dict: Возвращать результат как словарь
        
        Returns:
            Запись (словарь или кортеж) или None
        """
        return self.select_one(table, {id_column: record_id}, columns, as_dict)
    
    def select_all(self, table: str, columns: Optional[List[str]] = None,
                   order_by: Optional[str] = None, as_dict: bool = True) -> List[Dict[str, Any]]:
        """
        Выборка всех записей из таблицы
        
        Args:
            table: Имя таблицы
            columns: Список колонок для выборки (по умолчанию все)
            order_by: Сортировка (например, "id DESC")
            as_dict: Возвращать результат как словарь
        
        Returns:
            Список всех записей
        """
        return self.select(table, None, columns, order_by, None, as_dict)
    
    # ==================== UPDATE методы ====================
    
    def update(self, table: str, data: Dict[str, Any], where: Dict[str, Any]) -> int:
        """
        Обновление записей в таблице
        
        Args:
            table: Имя таблицы
            data: Словарь с данными для обновления {column: new_value}
            where: Условия WHERE в виде словаря {column: value}
        
        Returns:
            Количество обновленных записей
        """
        self._ensure_connected()
        
        if not data:
            raise ValueError("Данные для обновления не могут быть пустыми")
        if not where:
            raise ValueError("Условие WHERE обязательно для безопасности")
        
        set_clauses = []
        set_values = []
        for key, value in data.items():
            set_clauses.append(f"{key} = %s")
            set_values.append(value)
        
        where_clauses = []
        where_values = []
        for key, value in where.items():
            where_clauses.append(f"{key} = %s")
            where_values.append(value)
        
        query = f"UPDATE {table} SET {', '.join(set_clauses)} WHERE {' AND '.join(where_clauses)}"
        params = tuple(set_values + where_values)
        
        try:
            self.cursor.execute(query, params)
            self.connection.commit()
            return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            raise RuntimeError(f"Ошибка обновления данных: {e}")
    
    def update_by_id(self, table: str, record_id: Any, data: Dict[str, Any],
                    id_column: str = "id") -> int:
        """
        Обновление записи по ID
        
        Args:
            table: Имя таблицы
            record_id: Значение ID
            data: Словарь с данными для обновления {column: new_value}
            id_column: Имя колонки с ID (по умолчанию "id")
        
        Returns:
            Количество обновленных записей (обычно 1 или 0)
        """
        return self.update(table, data, {id_column: record_id})
    
    # ==================== DELETE методы ====================
    
    def delete(self, table: str, where: Dict[str, Any]) -> int:
        """
        Удаление записей из таблицы
        
        Args:
            table: Имя таблицы
            where: Условия WHERE в виде словаря {column: value}
        
        Returns:
            Количество удаленных записей
        """
        self._ensure_connected()
        
        if not where:
            raise ValueError("Условие WHERE обязательно для безопасности (для удаления всех используйте delete_all)")
        
        where_clauses = []
        where_values = []
        for key, value in where.items():
            where_clauses.append(f"{key} = %s")
            where_values.append(value)
        
        query = f"DELETE FROM {table} WHERE {' AND '.join(where_clauses)}"
        
        try:
            self.cursor.execute(query, tuple(where_values))
            self.connection.commit()
            return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            raise RuntimeError(f"Ошибка удаления данных: {e}")
    
    def delete_by_id(self, table: str, record_id: Any, id_column: str = "id") -> int:
        """
        Удаление записи по ID
        
        Args:
            table: Имя таблицы
            record_id: Значение ID
            id_column: Имя колонки с ID (по умолчанию "id")
        
        Returns:
            Количество удаленных записей (обычно 1 или 0)
        """
        return self.delete(table, {id_column: record_id})
    
    def delete_all(self, table: str) -> int:
        """
        Удаление всех записей из таблицы
        
        Args:
            table: Имя таблицы
        
        Returns:
            Количество удаленных записей
        """
        self._ensure_connected()
        
        query = f"DELETE FROM {table}"
        
        try:
            self.cursor.execute(query)
            self.connection.commit()
            return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            raise RuntimeError(f"Ошибка удаления данных: {e}")
    
    # ==================== Вспомогательные методы ====================
    
    def table_exists(self, table: str) -> bool:
        """
        Проверка существования таблицы
        
        Args:
            table: Имя таблицы
        
        Returns:
            True если таблица существует, False в противном случае
        """
        self._ensure_connected()
        
        query = """
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_schema = 'public' 
                AND table_name = %s
            );
        """
        
        try:
            self.cursor.execute(query, (table,))
            result = self.cursor.fetchone()
            return result[0] if result else False
        except psycopg2.Error as e:
            raise RuntimeError(f"Ошибка проверки существования таблицы: {e}")
    
    def get_table_columns(self, table: str) -> List[str]:
        """
        Получение списка колонок таблицы
        
        Args:
            table: Имя таблицы
        
        Returns:
            Список имен колонок
        """
        self._ensure_connected()
        
        query = """
            SELECT column_name 
            FROM information_schema.columns 
            WHERE table_schema = 'public' 
            AND table_name = %s
            ORDER BY ordinal_position;
        """
        
        try:
            self.cursor.execute(query, (table,))
            results = self.cursor.fetchall()
            return [row[0] for row in results]
        except psycopg2.Error as e:
            raise RuntimeError(f"Ошибка получения колонок таблицы: {e}")
    
    def count(self, table: str, where: Optional[Dict[str, Any]] = None) -> int:
        """
        Подсчет количества записей в таблице
        
        Args:
            table: Имя таблицы
            where: Условия WHERE в виде словаря {column: value} (опционально)
        
        Returns:
            Количество записей
        """
        self._ensure_connected()
        
        query = f"SELECT COUNT(*) FROM {table}"
        params = []
        
        if where:
            conditions = []
            for key, value in where.items():
                conditions.append(f"{key} = %s")
                params.append(value)
            query += " WHERE " + " AND ".join(conditions)
        
        try:
            self.cursor.execute(query, tuple(params) if params else None)
            result = self.cursor.fetchone()
            return result[0] if result else 0
        except psycopg2.Error as e:
            raise RuntimeError(f"Ошибка подсчета записей: {e}")
    
    # ==================== Транзакции ====================
    
    def begin_transaction(self):
        """Начало транзакции"""
        self._ensure_connected()
        self.connection.autocommit = False
    
    def commit(self):
        """Подтверждение транзакции"""
        self._ensure_connected()
        self.connection.commit()
        self.connection.autocommit = True
    
    def rollback(self):
        """Откат транзакции"""
        self._ensure_connected()
        self.connection.rollback()
        self.connection.autocommit = True
    
    def set_autocommit(self, value: bool):
        """Установка режима автокоммита"""
        self._ensure_connected()
        self.connection.autocommit = value
    
    # ==================== Специализированные методы для users и orders ====================
    
    def create_tables(self, drop_existing: bool = False):
        """
        Создание таблиц users и orders в базе данных
        
        Создает:
        - Таблицу users с полями: id, name, age
        - Таблицу orders с полями: id, user_id, amount, created_at
        - Внешний ключ с ON DELETE CASCADE
        
        Args:
            drop_existing: Если True, удаляет существующие таблицы перед созданием
        """
        self._ensure_connected()
        
        try:
            # Если нужно удалить существующие таблицы
            if drop_existing:
                # Сначала удаляем orders (из-за внешнего ключа), потом users
                drop_orders = "DROP TABLE IF EXISTS orders CASCADE;"
                drop_users = "DROP TABLE IF EXISTS users CASCADE;"
                self.cursor.execute(drop_orders)
                self.cursor.execute(drop_users)
                self.connection.commit()
                print("  Существующие таблицы удалены")
            
            # Проверяем, существуют ли таблицы
            users_exists = self.table_exists('users')
            orders_exists = self.table_exists('orders')
            
            if users_exists and not drop_existing:
                print("  Таблица 'users' уже существует, пропускаем создание")
            else:
                create_users_table = """
                CREATE TABLE IF NOT EXISTS users (
                    id   SERIAL PRIMARY KEY,
                    name TEXT NOT NULL,
                    age  INT CHECK (age >= 0)
                );
                """
                self.cursor.execute(create_users_table)
                if not users_exists:
                    print("  Таблица 'users' создана")
            
            if orders_exists and not drop_existing:
                print("  Таблица 'orders' уже существует, пропускаем создание")
            else:
                create_orders_table = """
                CREATE TABLE IF NOT EXISTS orders (
                    id         SERIAL PRIMARY KEY,
                    user_id    INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                    amount     NUMERIC(10,2) NOT NULL,
                    created_at TIMESTAMP DEFAULT NOW()
                );
                """
                self.cursor.execute(create_orders_table)
                if not orders_exists:
                    print("  Таблица 'orders' создана")
            
            self.connection.commit()
            
        except psycopg2.ProgrammingError as e:
            # Ошибка доступа или прав
            self.connection.rollback()
            error_msg = str(e)
            if "нет доступа" in error_msg.lower() or "permission denied" in error_msg.lower():
                raise RuntimeError(
                    f"Ошибка доступа к таблице: {e}\n"
                    f"Возможные решения:\n"
                    f"1. Убедитесь, что пользователь имеет права CREATE и DROP в базе данных\n"
                    f"2. Попробуйте подключиться от имени суперпользователя (postgres)\n"
                    f"3. Выполните: GRANT ALL PRIVILEGES ON DATABASE test TO ваш_пользователь;\n"
                    f"4. Или используйте: ALTER USER ваш_пользователь CREATEDB;"
                )
            else:
                raise RuntimeError(f"Ошибка создания таблиц: {e}")
        except psycopg2.Error as e:
            self.connection.rollback()
            raise RuntimeError(f"Ошибка создания таблиц: {e}")
    
    def add_user(self, name: str, age: int) -> int:
        """
        Добавление пользователя в таблицу users
        
        Args:
            name: Имя пользователя
            age: Возраст пользователя (должен быть >= 0)
        
        Returns:
            ID созданного пользователя
        
        Raises:
            RuntimeError: При ошибке выполнения запроса
            ValueError: При невалидных данных
        """
        self._ensure_connected()
        
        if age < 0:
            raise ValueError("Возраст не может быть отрицательным")
        
        query = "INSERT INTO users (name, age) VALUES (%s, %s) RETURNING id;"
        
        try:
            self.cursor.execute(query, (name, age))
            result = self.cursor.fetchone()
            # Коммитим только если не в транзакции (autocommit включен)
            if self.connection.autocommit:
                self.connection.commit()
            return result[0] if result else None
        except psycopg2.Error as e:
            if self.connection.autocommit:
                self.connection.rollback()
            raise RuntimeError(f"Ошибка добавления пользователя: {e}")
    
    def add_order(self, user_id: int, amount: float) -> int:
        """
        Добавление заказа в таблицу orders
        
        Args:
            user_id: ID пользователя (должен существовать в таблице users)
            amount: Сумма заказа (должна быть положительной)
        
        Returns:
            ID созданного заказа
        
        Raises:
            RuntimeError: При ошибке выполнения запроса
            ValueError: При невалидных данных
        """
        self._ensure_connected()
        
        if amount <= 0:
            raise ValueError("Сумма заказа должна быть положительной")
        
        query = "INSERT INTO orders (user_id, amount) VALUES (%s, %s) RETURNING id;"
        
        try:
            self.cursor.execute(query, (user_id, amount))
            result = self.cursor.fetchone()
            # Коммитим только если не в транзакции (autocommit включен)
            if self.connection.autocommit:
                self.connection.commit()
            return result[0] if result else None
        except psycopg2.IntegrityError as e:
            if self.connection.autocommit:
                self.connection.rollback()
            raise RuntimeError(f"Ошибка добавления заказа: пользователь с ID {user_id} не существует")
        except psycopg2.Error as e:
            if self.connection.autocommit:
                self.connection.rollback()
            raise RuntimeError(f"Ошибка добавления заказа: {e}")
    
    def get_user_totals(self) -> List[Dict[str, Any]]:
        """
        Получение суммы заказов по каждому пользователю
        
        Выполняет LEFT JOIN для показа всех пользователей, даже без заказов.
        Сортирует по сумме заказов по убыванию.
        
        Returns:
            Список словарей с ключами: name, total_amount
            total_amount может быть None для пользователей без заказов
        """
        self._ensure_connected()
        
        query = """
        SELECT 
            u.name,
            COALESCE(SUM(o.amount), 0) AS total_amount
        FROM users u
        LEFT JOIN orders o ON u.id = o.user_id
        GROUP BY u.id, u.name
        ORDER BY total_amount DESC;
        """
        
        try:
            self.cursor.execute(query)
            results = self.cursor.fetchall()
            
            # Преобразуем в список словарей для удобства
            return [
                {
                    'name': row[0],
                    'total_amount': float(row[1]) if row[1] is not None else 0.0
                }
                for row in results
            ]
        except psycopg2.Error as e:
            raise RuntimeError(f"Ошибка получения суммы заказов: {e}")
    
    def close(self):
        """Закрытие подключения к базе данных"""
        if self.dict_cursor:
            self.dict_cursor.close()
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
    
    def __enter__(self):
        """Поддержка контекстного менеджера (with statement)"""
        if not self.connection:
            self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Закрытие подключения при выходе из контекста"""
        if exc_type:
            self.rollback()
        self.close()
    
    # Обратная совместимость (алиас для старого имени класса)
    @classmethod
    def from_connection(cls, *args, **kwargs):
        """Создание экземпляра (для обратной совместимости)"""
        return cls(*args, **kwargs)


# Алиас для обратной совместимости
PostgreSQLConnection = PostgreSQLDriver


def connect_from_env() -> Optional[PostgreSQLDriver]:
    """
    Создание подключения используя переменные из файла .env или переменные окружения
    
    Переменные окружения (должны быть в файле .env):
        PG_HOST - адрес сервера
        PG_PORT - порт
        PG_DATABASE - имя базы данных
        PG_USER - пользователь
        PG_PASSWORD - пароль
    
    Returns:
        Объект PostgreSQLDriver или None
    """
    try:
        conn = PostgreSQLDriver(auto_connect=True)  # Параметры загрузятся из .env автоматически
        return conn
    except Exception:
        return None


# Пример использования
if __name__ == "__main__":
    print("=" * 60)
    print("Примеры использования PostgreSQLDriver с CRUD-операциями")
    print("=" * 60)
    
    try:
        with PostgreSQLDriver() as db:
            # Проверка подключения
            result = db.execute_query("SELECT version();", fetch=True)
            if result:
                print(f"✓ Подключено к PostgreSQL: {result[0][0][:50]}...")
            
            # Создание тестовой таблицы
            create_table_query = """
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                email VARCHAR(100) UNIQUE NOT NULL,
                age INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
            db.execute_query(create_table_query, fetch=False)
            print("✓ Таблица users создана или уже существует")
            
            print("\n" + "-" * 60)
            print("CREATE операции")
            print("-" * 60)
            
            # CREATE: Вставка одной записи
            user_id = db.insert('users', {
                'name': 'Иван Иванов',
                'email': 'ivan@example.com',
                'age': 25
            })
            print(f"✓ Создан пользователь с ID: {user_id}")
            
            # CREATE: Вставка еще одной записи
            user_id2 = db.insert('users', {
                'name': 'Мария Петрова',
                'email': 'maria@example.com',
                'age': 30
            })
            print(f"✓ Создан пользователь с ID: {user_id2}")
            
            # CREATE: Массовая вставка
            new_users = db.insert_many('users', [
                {'name': 'Петр Сидоров', 'email': 'petr@example.com', 'age': 28},
                {'name': 'Анна Козлова', 'email': 'anna@example.com', 'age': 22}
            ])
            print(f"✓ Массово создано пользователей: {new_users}")
            
            print("\n" + "-" * 60)
            print("READ операции")
            print("-" * 60)
            
            # READ: Выборка всех записей
            all_users = db.select_all('users', order_by='id')
            print(f"✓ Всего пользователей: {len(all_users)}")
            for user in all_users:
                print(f"  ID: {user['id']}, Имя: {user['name']}, Email: {user['email']}, Возраст: {user['age']}")
            
            # READ: Выборка одной записи по условию
            user = db.select_one('users', {'email': 'ivan@example.com'})
            if user:
                print(f"\n✓ Найден пользователь: {user['name']} ({user['email']})")
            
            # READ: Выборка по ID
            user_by_id = db.select_by_id('users', user_id)
            if user_by_id:
                print(f"✓ Пользователь по ID {user_id}: {user_by_id['name']}")
            
            # READ: Выборка с условиями
            young_users = db.select('users', {'age': 25}, order_by='name', limit=10)
            print(f"\n✓ Пользователи возрастом 25 лет: {len(young_users)}")
            
            # READ: Подсчет записей
            total_count = db.count('users')
            print(f"✓ Всего записей в таблице: {total_count}")
            
            print("\n" + "-" * 60)
            print("UPDATE операции")
            print("-" * 60)
            
            # UPDATE: Обновление по ID
            updated = db.update_by_id('users', user_id, {'age': 26, 'name': 'Иван Иванов (обновлен)'})
            print(f"✓ Обновлено записей: {updated}")
            
            # UPDATE: Обновление по условию
            updated = db.update('users', {'age': 31}, {'email': 'maria@example.com'})
            print(f"✓ Обновлено записей по условию: {updated}")
            
            # Проверка обновления
            updated_user = db.select_by_id('users', user_id)
            if updated_user:
                print(f"✓ Обновленный пользователь: {updated_user['name']}, возраст: {updated_user['age']}")
            
            print("\n" + "-" * 60)
            print("DELETE операции")
            print("-" * 60)
            
            # DELETE: Удаление по ID
            deleted = db.delete_by_id('users', user_id2)
            print(f"✓ Удалено записей по ID: {deleted}")
            
            # DELETE: Удаление по условию
            deleted = db.delete('users', {'email': 'petr@example.com'})
            print(f"✓ Удалено записей по условию: {deleted}")
            
            # Проверка после удаления
            remaining_count = db.count('users')
            print(f"✓ Осталось записей в таблице: {remaining_count}")
            
            print("\n" + "-" * 60)
            print("Вспомогательные методы")
            print("-" * 60)
            
            # Проверка существования таблицы
            exists = db.table_exists('users')
            print(f"✓ Таблица 'users' существует: {exists}")
            
            # Получение колонок таблицы
            columns = db.get_table_columns('users')
            print(f"✓ Колонки таблицы 'users': {', '.join(columns)}")
            
            print("\n" + "=" * 60)
            print("Все операции выполнены успешно!")
            print("=" * 60)
    
    except Exception as e:
        print(f"✗ Ошибка: {e}")
        import traceback
        traceback.print_exc()

