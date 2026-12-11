import pandas as pd

path = r"C:\Users\barba\Documents\GitHub\PBL-converter\elb_input\2026-06\biblio.json"

df = pd.read_json(path)

print(df.shape)
print(df.columns)



with open(path, encoding="utf-8") as f:
    for i in range(5):
        print(repr(f.readline()))
        
        
with open(path, "rb") as f:
    f.seek(-300, 2)      # przejdź 300 bajtów od końca
    print(f.read().decode("utf-8", errors="replace"))
    
    
    
    
import json

path = r"C:\Users\barba\Documents\GitHub\PBL-converter\elb_input\2026-06\biblio.json"

with open(path, encoding="utf-8") as f:
    data = json.load(f)

print(type(data))
print(len(data))


path = r"C:\Users\barba\Documents\GitHub\PBL-converter\elb_input\2026-06\biblio.json"

line_no = 501055

with open(path, encoding="utf-8") as f:
    for i, line in enumerate(f, start=1):
        if line_no - 3 <= i <= line_no + 3:
            print(f"{i}: {repr(line)}")
            
            
            
input_file = r"C:\Users\barba\Documents\GitHub\PBL-converter\elb_input\2026-06\biblio.json"
output_file = r"C:\Users\barba\Documents\GitHub\PBL-converter\elb_input\2026-06\biblio_fixed.json"

with open(input_file, "r", encoding="utf-8") as fin, \
     open(output_file, "w", encoding="utf-8") as fout:

    previous_line = None

    for line in fin:
        if line.strip() == ",":
            # pomijamy linię zawierającą wyłącznie przecinek
            continue
        fout.write(line)

print("Gotowe.")



import json

with open(output_file, encoding="utf-8") as f:
    data = json.load(f)

print(len(data))

#%%
from collections import Counter

genre_major = Counter()

def find_genre_major(obj):
    if isinstance(obj, dict):
        for key, value in obj.items():
            if key == "genreMajor":
                if isinstance(value, list):
                    for v in value:
                        genre_major[str(v)] += 1
                else:
                    genre_major[str(value)] += 1
            else:
                find_genre_major(value)

    elif isinstance(obj, list):
        for item in obj:
            find_genre_major(item)

for rec in data:
    find_genre_major(rec)

print(f"Liczba różnych wartości: {len(genre_major)}")
print()

for value, count in genre_major.most_common():
    print(f"{value}: {count}")
        
    
    
    
    

roles = Counter()

for rec in data:
    persons = rec.get("persons", {})
    
    for person in persons.get("all", []):
        role = person.get("role")

        if role is None:
            continue

        if isinstance(role, list):
            for r in role:
                roles[r] += 1
        else:
            roles[role] += 1

print(f"Liczba różnych ról: {len(roles)}\n")

for role, count in roles.most_common():
    print(f"{role}: {count}")
    
    


#%% pole role

from collections import Counter

person_roles = Counter()

for rec in data:
    persons = rec.get("persons", {})

    for person in persons.get("all", {}).values():
        role = person.get("role")
        if role:
            person_roles[role] += 1

print(f"Liczba różnych wartości: {len(person_roles)}\n")

for role, count in person_roles.most_common():
    print(f"{role}: {count}")
    
    
#%% pole roles

from collections import Counter

person_roles = Counter()

for rec in data:
    persons = rec.get("persons", {})

    for person in persons.get("all", {}).values():
        roles = person.get("roles", {})

        if isinstance(roles, dict):
            for value in roles.values():
                person_roles[value] += 1

print(f"Liczba różnych wartości: {len(person_roles)}\n")

for role, count in person_roles.most_common():
    print(f"{role}: {count}")
    
  
    
  
    
    
    
    
    
    
    
    
    
    
    
    
    
    
    
    

        