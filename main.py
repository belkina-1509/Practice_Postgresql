"""
Пример использования PostgreSQLDriver для работы с таблицами users и orders
Демонстрирует создание таблиц, вставку данных, агрегирующие запросы и обработку ошибок
"""

from postgres_driver import PostgreSQLDriver
import psycopg2
import sys


def print_separator(title: str = ""):
    """Печать разделителя с заголовком"""
    if title:
        print("\n" + "=" * 60)
        print(title)
        print("=" * 60)
    else:
        print("-" * 60)


def main():
    """Основная функция демонстрации"""
    
    # Инициализация подключения к базе данных 'test'
    # Параметры подключения загружаются из .env файла
    db = None
    
    try:
        print("=" * 60)
        print("ДЕМОНСТРАЦИЯ РАБОТЫ С POSTGRESQL DRIVER")
        print("База данных: test")
        print("=" * 60)
        
        # Подключение к базе данных 'test'
        # Если база данных не существует, нужно создать её вручную:
        # CREATE DATABASE test;
        db = PostgreSQLDriver(database='test')
        
        print_separator("1. СОЗДАНИЕ ТАБЛИЦ")
        
        # Создание таблиц users и orders
        # Если таблицы уже существуют и нужно их пересоздать, используйте drop_existing=True
        try:
            db.create_tables(drop_existing=False)
            print("✓ Таблицы users и orders успешно созданы или уже существуют")
            print("  - users: id, name, age")
            print("  - orders: id, user_id, amount, created_at")
            print("  - Связь: orders.user_id -> users.id (ON DELETE CASCADE)")
        except RuntimeError as e:
            # Если ошибка доступа, пробуем удалить и пересоздать
            error_msg = str(e).lower()
            if "нет доступа" in error_msg or "permission" in error_msg:
                print("\n⚠ Попытка удалить существующие таблицы и пересоздать...")
                try:
                    db.create_tables(drop_existing=True)
                    print("✓ Таблицы успешно пересозданы")
                except Exception as retry_error:
                    print(f"✗ Не удалось пересоздать таблицы: {retry_error}")
                    raise
            else:
                raise
        
        print_separator("2. ДОБАВЛЕНИЕ ПОЛЬЗОВАТЕЛЕЙ И ЗАКАЗОВ")
        
        # Использование транзакции для вставки данных
        # Все операции выполняются в одной транзакции
        db.begin_transaction()
        
        try:
            # Добавление пользователей (минимум 3)
            print("\nДобавление пользователей:")
            user1_id = db.add_user('Иван Петров', 25)
            print(f"  ✓ Пользователь 1: Иван Петров (возраст: 25) - ID: {user1_id}")
            
            user2_id = db.add_user('Мария Иванова', 30)
            print(f"  ✓ Пользователь 2: Мария Иванова (возраст: 30) - ID: {user2_id}")
            
            user3_id = db.add_user('Алексей Сидоров', 28)
            print(f"  ✓ Пользователь 3: Алексей Сидоров (возраст: 28) - ID: {user3_id}")
            
            user4_id = db.add_user('Елена Козлова', 22)
            print(f"  ✓ Пользователь 4: Елена Козлова (возраст: 22) - ID: {user4_id}")
            
            # Добавление заказов (минимум 2 у разных пользователей)
            print("\nДобавление заказов:")
            order1_id = db.add_order(user1_id, 1250.50)
            print(f"  ✓ Заказ 1: пользователь {user1_id}, сумма: 1250.50 - ID: {order1_id}")
            
            order2_id = db.add_order(user1_id, 750.25)
            print(f"  ✓ Заказ 2: пользователь {user1_id}, сумма: 750.25 - ID: {order2_id}")
            
            order3_id = db.add_order(user2_id, 2100.00)
            print(f"  ✓ Заказ 3: пользователь {user2_id}, сумма: 2100.00 - ID: {order3_id}")
            
            order4_id = db.add_order(user2_id, 500.75)
            print(f"  ✓ Заказ 4: пользователь {user2_id}, сумма: 500.75 - ID: {order4_id}")
            
            order5_id = db.add_order(user3_id, 3200.00)
            print(f"  ✓ Заказ 5: пользователь {user3_id}, сумма: 3200.00 - ID: {order5_id}")
            
            # Коммит транзакции
            db.commit()
            print("\n✓ Транзакция успешно завершена")
            
        except Exception as e:
            # Откат транзакции в случае ошибки
            db.rollback()
            print(f"\n✗ Ошибка в транзакции, выполнен откат: {e}")
            raise
        
        print_separator("3. АГРЕГИРУЮЩИЙ ЗАПРОС: СУММА ЗАКАЗОВ ПО ПОЛЬЗОВАТЕЛЯМ")
        
        # Получение суммы заказов по каждому пользователю
        # LEFT JOIN показывает всех пользователей, даже без заказов
        # Сортировка по сумме по убыванию
        user_totals = db.get_user_totals()
        
        print("\nРезультат запроса (LEFT JOIN + SUM + GROUP BY):")
        print(f"{'Имя пользователя':<30} {'Сумма заказов':>15}")
        print("-" * 50)
        
        for user_total in user_totals:
            name = user_total['name']
            total = user_total['total_amount']
            # Форматирование суммы с двумя знаками после запятой
            total_str = f"{total:.2f}"
            print(f"{name:<30} {total_str:>15}")
        
        print(f"\n✓ Всего пользователей: {len(user_totals)}")
        print("  (включая пользователей без заказов)")
        
        print_separator("4. ПРОВЕРКА ON DELETE CASCADE")
        
        # Проверка работы ON DELETE CASCADE
        # Удаляем пользователя с заказами
        print("\nПроверка ON DELETE CASCADE:")
        print(f"  Удаление пользователя {user1_id} (Иван Петров) с заказами...")
        
        # Подсчет заказов до удаления
        orders_before = db.count('orders', {'user_id': user1_id})
        print(f"  Заказов у пользователя до удаления: {orders_before}")
        
        # Удаление пользователя
        deleted_users = db.delete_by_id('users', user1_id)
        print(f"  ✓ Удалено пользователей: {deleted_users}")
        
        # Проверка, что заказы тоже удалились
        orders_after = db.count('orders', {'user_id': user1_id})
        print(f"  Заказов у пользователя после удаления: {orders_after}")
        
        if orders_after == 0:
            print("  ✓ ON DELETE CASCADE работает корректно: заказы удалены автоматически")
        else:
            print("  ✗ Ошибка: заказы не были удалены")
        
        # Повторный запрос суммы заказов
        print("\nОбновленный список сумм заказов:")
        user_totals_after = db.get_user_totals()
        print(f"{'Имя пользователя':<30} {'Сумма заказов':>15}")
        print("-" * 50)
        for user_total in user_totals_after:
            name = user_total['name']
            total = user_total['total_amount']
            total_str = f"{total:.2f}"
            print(f"{name:<30} {total_str:>15}")
        
        print_separator("5. ОБРАБОТКА ОШИБОК")
        
        # Демонстрация обработки ошибок
        print("\nДемонстрация обработки ошибок:")
        
        # Попытка добавить пользователя с отрицательным возрастом
        try:
            db.add_user('Тест', -5)
        except ValueError as e:
            print(f"  ✓ Обработана ошибка валидации: {e}")
        
        # Попытка добавить заказ для несуществующего пользователя
        try:
            db.add_order(99999, 100.00)
        except RuntimeError as e:
            print(f"  ✓ Обработана ошибка внешнего ключа: {e}")
        
        # Попытка добавить заказ с отрицательной суммой
        try:
            db.add_order(user2_id, -100.00)
        except ValueError as e:
            print(f"  ✓ Обработана ошибка валидации суммы: {e}")
        
        print_separator()
        print("=" * 60)
        print("ДЕМОНСТРАЦИЯ ЗАВЕРШЕНА УСПЕШНО!")
        print("=" * 60)
        
    except UnicodeDecodeError as e:
        print(f"\n✗ Ошибка кодировки: {e}")
        print("  Проблема с кодировкой параметров подключения.")
        print("\n  Решение:")
        print("  1. Запустите утилиту диагностики:")
        print("     python fix_encoding.py")
        print("  2. Или создайте новый .env файл:")
        print("     python fix_encoding.py --fix")
        print("  3. Убедитесь, что файл .env сохранен в кодировке UTF-8")
        print("  4. Используйте только латинские буквы и цифры в пароле")
        print("  5. Проверьте, что в пароле нет специальных символов")
        sys.exit(1)
    
    except psycopg2.OperationalError as e:
        print(f"\n✗ Ошибка подключения к базе данных: {e}")
        print("  Убедитесь, что:")
        print("  1. PostgreSQL запущен")
        print("  2. База данных 'test' существует (CREATE DATABASE test;)")
        print("  3. Параметры подключения в .env файле корректны")
        sys.exit(1)
    
    except psycopg2.Error as e:
        print(f"\n✗ Ошибка PostgreSQL: {e}")
        sys.exit(1)
    
    except ConnectionError as e:
        print(f"\n✗ Ошибка подключения: {e}")
        error_msg = str(e).lower()
        if "кодировки" in error_msg or "encoding" in error_msg or "decode" in error_msg:
            print("\n  Решение проблемы с кодировкой:")
            print("  1. Запустите утилиту диагностики:")
            print("     python fix_encoding.py")
            print("  2. Или создайте новый чистый .env файл:")
            print("     python fix_encoding.py --fix")
            print("  3. Убедитесь, что файл .env сохранен в кодировке UTF-8")
            print("  4. Используйте только латинские буквы и цифры в пароле")
            print("  5. Если пароль содержит специальные символы, замените их")
        sys.exit(1)
    
    except RuntimeError as e:
        error_msg = str(e).lower()
        if "нет доступа" in error_msg or "permission" in error_msg or "доступ к таблице" in error_msg:
            print(f"\n✗ Ошибка доступа к базе данных: {e}")
            print("\n  Возможные решения:")
            print("  1. Подключитесь к PostgreSQL от имени суперпользователя:")
            print("     psql -U postgres -d test")
            print("  2. Выполните команды для предоставления прав:")
            print("     GRANT ALL PRIVILEGES ON DATABASE test TO ваш_пользователь;")
            print("     GRANT ALL PRIVILEGES ON SCHEMA public TO ваш_пользователь;")
            print("     ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO ваш_пользователь;")
            print("  3. Или создайте пользователя с правами CREATEDB:")
            print("     ALTER USER ваш_пользователь CREATEDB;")
            print("  4. Если таблицы уже существуют, удалите их вручную:")
            print("     DROP TABLE IF EXISTS orders CASCADE;")
            print("     DROP TABLE IF EXISTS users CASCADE;")
        else:
            print(f"\n✗ Ошибка выполнения запроса: {e}")
        sys.exit(1)
    
    except Exception as e:
        print(f"\n✗ Неожиданная ошибка: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    
    finally:
        # Гарантированное закрытие соединения
        if db:
            try:
                db.close()
                print("\n✓ Соединение с базой данных закрыто")
            except Exception as e:
                print(f"\n⚠ Предупреждение при закрытии соединения: {e}")


if __name__ == "__main__":
    main()

