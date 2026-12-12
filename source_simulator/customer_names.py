"""Deterministic, synthetic Indian customer names for demo data."""

INDIAN_FIRST_NAMES = (
    "Aarav", "Aditi", "Aditya", "Ananya", "Anika", "Arjun", "Diya", "Ishaan",
    "Kavya", "Kiran", "Meera", "Nandini", "Neha", "Nikhil", "Pooja", "Pranav",
    "Rahul", "Riya", "Rohan", "Saanvi", "Sahil", "Shreya", "Siddharth", "Tanvi",
    "Varun", "Vedant", "Vikram", "Yash", "Zoya", "Anil", "Deepak", "Isha",
)

INDIAN_LAST_NAMES = (
    "Sharma", "Verma", "Mehta", "Patel", "Iyer", "Nair", "Reddy", "Menon",
    "Kapoor", "Malhotra", "Bhatia", "Chopra", "Joshi", "Kulkarni", "Deshmukh",
    "Mishra", "Tiwari", "Agarwal", "Gupta", "Singh", "Khan", "Das", "Chatterjee",
    "Banerjee", "Rao", "Pillai", "Shah", "Saxena", "Sinha", "Ghosh", "Naidu",
)


def customer_name(customer_id: str) -> str:
    """Return a repeatable Indian name without storing personal information."""
    digits = "".join(character for character in str(customer_id) if character.isdigit())
    numeric_id = int(digits or "0")
    first = INDIAN_FIRST_NAMES[numeric_id % len(INDIAN_FIRST_NAMES)]
    last = INDIAN_LAST_NAMES[(numeric_id // len(INDIAN_FIRST_NAMES)) % len(INDIAN_LAST_NAMES)]
    return f"{first} {last}"
