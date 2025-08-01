# Gerekli kütüphaneleri ve modülleri içeri aktarıyoruz.
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, EmailStr
from typing import List
from datetime import datetime
import json
from fastapi.middleware.cors import CORSMiddleware

# Sadece RabbitMQ ile konuşacak olan yardımcı dosyamızı içeri aktarıyoruz.
from RabbitMQ_yardimci import send_message_to_queue, receive_messages_from_queue

# --- 1. Adım: FastAPI Uygulamasını Oluşturma ---
# Tüm API işlemleri bu 'app' nesnesi üzerinden yönetilecek.
app = FastAPI()

# --- 2. Adım: CORS Ayarları ---
# Frontend'den (index.html) gelecek isteklere izin vermek için gereklidir.
# "*" tüm adreslerden gelen isteklere izin verir. Bu, lokal ağda test yaparken
# IP adresi sorunları yaşamamak için en kolay yöntemdir.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ------------------------------------------------------------------------------------
# Veri Modelleri (Pydantic ile)
# API'ye gelen verilerin doğru formatta olduğunu kontrol ederler.
# ------------------------------------------------------------------------------------

# Giriş yapmak için frontend'den gelecek olan e-posta ve şifre modelidir.
class UserLogin(BaseModel):
    email: EmailStr
    password: str


# Mesaj göndermek için frontend'den gelecek olan veri modelidir.
class Message(BaseModel):
    sender_email: EmailStr
    receiver_email: EmailStr
    subject: str
    content: str
    timestamp: str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')


# ------------------------------------------------------------------------------------
# Başlangıç Verisi Yükleme
# ------------------------------------------------------------------------------------

# Uygulama başladığında, kullanıcı bilgilerini "kullanicilar.json" dosyasından okuyoruz.
with open("kullanicilar.json", "r", encoding="utf-8") as f:
    users_data = json.load(f)

# E-posta ve ID'lerden kullanıcı bilgilerine hızlıca ulaşmak için sözlük (map) yapıları oluşturuyoruz.
# Bu, her istekte tüm listeyi tekrar tekrar gezmekten çok daha verimlidir.
email_to_user_map = {user["email"]: user for user in users_data}
id_to_user_map = {user["id"]: user for user in users_data}


# ------------------------------------------------------------------------------------
# API Endpoint'leri (Uygulamanın Dışarıya Açılan Kapıları)
# ------------------------------------------------------------------------------------

@app.get("/")
def read_root():
    """Ana adrese gidildiğinde basit bir karşılama mesajı döndürür."""
    return {"mesaj": "Basit Mail Uygulaması API"}


@app.get("/users")
def get_users():
    """Tüm kullanıcıları listeler. Güvenlik için şifreleri yanıttan çıkarır."""
    users_without_passwords = []
    for user in users_data:
        # Her kullanıcının sözlüğünden 'password' anahtarını hariç tutarak yeni bir liste oluşturuyoruz.
        user_info = {"id": user["id"], "name": user["name"], "email": user["email"]}
        users_without_passwords.append(user_info)
    return users_without_passwords


@app.post("/login")
def login(user_credentials: UserLogin):
    """Kullanıcının e-posta ve şifresini kontrol ederek giriş yapmasını sağlar."""
    user = email_to_user_map.get(user_credentials.email)

    # Kullanıcı JSON dosyasında yoksa hata döndür.
    if not user:
        raise HTTPException(status_code=404, detail="Kullanıcı bulunamadı.")

    # Kullanıcının girdiği şifre ile JSON dosyasındaki şifre eşleşmiyorsa hata döndür.
    if user.get("password") != user_credentials.password:
        raise HTTPException(status_code=401, detail="Hatalı şifre.")

    # Giriş başarılıysa, şifre hariç diğer kullanıcı bilgilerini frontend'e gönder.
    return {"status": "Giriş başarılı.", "user": {"name": user["name"], "email": user["email"]}}


@app.post("/messages")
def send_message(msg: Message):
    """Yeni bir mesajı alır ve RabbitMQ kuyruğuna gönderir."""
    sender = email_to_user_map.get(msg.sender_email)
    receiver = email_to_user_map.get(msg.receiver_email)

    if not sender or not receiver:
        raise HTTPException(status_code=404, detail="Gönderici veya alıcı bulunamadı.")

    # Kuyruğa gönderilecek mesaj objesini hazırlıyoruz.
    message_to_queue = {
        "sender_id": sender["id"],
        "receiver_id": receiver["id"],
        "sender_name": sender["name"],  # Alıcının gelen kutusunda göstermek için ismi de ekliyoruz.
        "subject": msg.subject,
        "content": msg.content,
        "timestamp": msg.timestamp
    }

    send_message_to_queue(message_to_queue)
    return {"status": "Mesaj başarıyla gönderildi."}


@app.get("/messages/{user_email}")
def get_messages(user_email: EmailStr):
    """Belirli bir kullanıcının okunmamış mesajlarını RabbitMQ kuyruğundan çeker."""
    target_user = email_to_user_map.get(user_email)
    if not target_user:
        raise HTTPException(status_code=404, detail="Kullanıcı bulunamadı.")

    receiver_id = target_user["id"]

    # Yardımcı fonksiyonu çağırarak sadece bu kullanıcıya ait mesajları kuyruktan alıyoruz.
    messages = receive_messages_from_queue(receiver_id)

    return {"messages": messages}
