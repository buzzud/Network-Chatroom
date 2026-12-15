
# 組員：吳奕萱、413262251 周汶宸、413262304 劉品禎、413262330 胡蘊安、413262354

import socket
import threading

HOST = "127.0.0.1"
PORT = 5000
MAX_LINE = 8192

# 暱稱對應連線 Socket；每個連線另有專屬傳送鎖。
clients = {}
send_locks = {}
clients_lock = threading.Lock()


def read_message(reader):
    """從 TCP 串流讀取一則以換行分隔的 UTF-8 訊息。"""
    data = reader.readline(MAX_LINE + 1)
    if not data:
        return None
    if len(data) > MAX_LINE or not data.endswith(b"\n"):
        raise ValueError("訊息過長或格式錯誤")
    return data.decode("utf-8").rstrip("\r\n")


def send_packet(conn, header, payload=b""):
    """同一連線的標頭及選用二進位內容必須在同一把鎖內送出。"""
    if "\n" in header or "\r" in header:
        raise ValueError("標頭不可包含換行")
    data = (header + "\n").encode("utf-8")
    if len(data) > MAX_LINE:
        raise ValueError("訊息過長")
    with clients_lock:
        lock = send_locks.get(conn)
    if lock is None:
        raise ConnectionError("連線已關閉")
    with lock:
        with clients_lock:
            if send_locks.get(conn) is not lock:
                raise ConnectionError("連線已關閉")
        conn.sendall(data)
        if payload:
            conn.sendall(payload)


def send_message(conn, message):
    send_packet(conn, message)


def get_online_users():
    with clients_lock:
        return list(clients.keys())


def get_client(nickname):
    """提供 B、C 組員依暱稱尋找目標 Socket。"""
    with clients_lock:
        return clients.get(nickname)


def broadcast(message, exclude=None):
    # 先取得快照，避免傳送網路資料時長時間占用共用資料鎖。
    with clients_lock:
        connections = list(clients.values())
    for conn in connections:
        if conn is not exclude:
            try:
                send_message(conn, message)
            except OSError:
                pass


def handle_extra_command(conn, nickname, command, args, reader):
    """B/C/D 功能整合入口：完成處理回傳 True，未處理回傳 False。"""
    # B：MSG、PM（使用 broadcast、get_client、send_message）
    # C：FILE（以同一 reader 讀取指定長度內容，再使用 send_packet）
    # D：GAME、GUESS、HISTORY（使用自己的遊戲鎖與紀錄鎖）
    return False


def handle_client(conn, addr):
    nickname = None
    announced = False
    quit_requested = False
    send_lock = threading.RLock()
    with clients_lock:
        send_locks[conn] = send_lock
    print(f"Client 已連線：{addr}")

    try:
        with conn.makefile("rb") as reader:
            # 登入前只接受 LOGIN 或 QUIT 指令。
            while nickname is None:
                message = read_message(reader)
                if message is None:
                    return
                if message == "QUIT":
                    quit_requested = True
                    return
                if not message.startswith("LOGIN "):
                    send_message(conn, "ERROR 請輸入暱稱")
                    continue
                name = message[6:].strip()
                if (not 1 <= len(name) <= 20 or
                        any(c.isspace() or not c.isprintable() for c in name)):
                    send_message(conn, "ERROR 暱稱須為1至20字且不可包含空白或控制字元")
                    continue

                # 檢查及登記須在同一把鎖內，防止同時登入同名。
                # 傳送鎖確保 OK 一定早於其他執行緒送來的通知。
                with send_lock:
                    with clients_lock:
                        if name not in clients:
                            clients[name] = conn
                            nickname = name
                    if nickname is None:
                        send_message(conn, "ERROR 暱稱已被使用")
                        continue
                    send_message(conn, f"OK 歡迎 {nickname} 加入聊天室！")

                announced = True
                print(f"{nickname} 已登入")
                broadcast(f"[系統] {nickname} 已加入聊天室", exclude=conn)

            # 登入成功後，持續接收並分派指令。
            while True:
                message = read_message(reader)
                if message is None:
                    break
                command, _, args = message.partition(" ")
                if command == "LIST" and not args:
                    users = get_online_users()
                    # 拆成多行可避免非常長的線上名單超過單則上限。
                    text = f"目前線上 {len(users)} 人：" + "、".join(users)
                    if len((text + "\n").encode("utf-8")) <= MAX_LINE:
                        send_message(conn, text)
                    else:
                        send_message(conn, f"目前線上 {len(users)} 人：")
                        for user in users:
                            send_message(conn, user)
                elif command == "QUIT" and not args:
                    quit_requested = True
                    break
                elif handle_extra_command(conn, nickname, command, args, reader):
                    continue
                elif command == "FILE":
                    # 尚未整合檔案接收時，不可把二進位資料當文字解析。
                    send_message(conn, "ERROR 檔案傳輸尚未整合，連線將關閉")
                    break
                else:
                    send_message(conn, "ERROR 此功能尚未整合或指令錯誤")

    except (OSError, UnicodeError, ValueError) as error:
        print(f"連線錯誤：{addr} {error}")
    finally:
        # 正常登出及意外斷線使用同一套清理流程。
        with send_lock:
            with clients_lock:
                if nickname is not None and clients.get(nickname) is conn:
                    del clients[nickname]
            if quit_requested:
                try:
                    send_message(conn, "BYE 再見！")
                except OSError:
                    pass
            with clients_lock:
                send_locks.pop(conn, None)
            conn.close()
        if announced:
            print(f"{nickname} 已離線")
            broadcast(f"[系統] {nickname} 已離開聊天室")
        print(f"Client 已斷線：{addr}")


def main():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.bind((HOST, PORT))
        server.listen(10)
        # 定期結束 accept 的等待，方便 Windows 使用 Ctrl+C 停止。
        server.settimeout(0.5)
        print("Server 已啟動")
        print(f"正在監聽 {HOST}:{PORT}")
        try:
            while True:
                try:
                    conn, addr = server.accept()
                except socket.timeout:
                    continue
                conn.setblocking(True)
                threading.Thread(
                    target=handle_client,
                    args=(conn, addr),
                    daemon=True
                ).start()
        except KeyboardInterrupt:
            print("\nServer 已停止")


if __name__ == "__main__":
    main()
