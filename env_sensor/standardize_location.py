"""
standardize_location.py

Purpose:
    Lightly cleans and standardizes free-text environmental sensor locations into 
    fewer unique locations.  Examples include correcting typos, standardizing
    compound words, removing trailing punctuation, and coverting to lower case text.

    Downstream analysis may benefit from doing additional standardization, depending 
    on the research question being explored.

Input:
    A CSV file containing raw, unstandardized location strings (e.g., exported 
    from similar database). The script expects a pandas compatible table structure
    with a location column, which for our process was 'dvenvlocn', representing the 
    environmental sensor device location.

Output:
    Generates a revised CSV with standardized locations. Additionally, it provides 
    a console summary reporting the reduction in unique location strings, 
    allowing researchers to audit the cleaning process.

Usage:
    python standardize_location.py --visit-table ./data/raw_locations.csv --show-locs

Dependencies:
    - pandas (pip install pandas)

License:
    See the LICENSE file in the repository root for full details.
"""



import argparse
import pandas as pd
import re
import string

# Dictionary of standardizations
std_loc_y3 = {
    "location not provided": [
        'pt not responding to req for env sens location details',
        'N/A. Participant did not specify location and cannot contact.',
        'n/a. participant did not specify location and cannot contact', 
        'N/A'
    ],
    "living room": [
        'living room', 'living room.',
        'Living Room',  'Living room', 'Living room.',
        'Livingroom',
        'LIVING ROOM', 'livingroom',
        'Both in the living room (check comments)',
        'both in the living room (check comments)',
    ],
    "dining room": [
        'dining room', 'dining roon'
    ],     
}

def strip_white_punc(loc_text_in):
    if pd.isna(loc_text_in):
        return loc_text_in
    loc_text = loc_text_in.strip()
    remove_specified_punctuation = "!?."
    return loc_text.rstrip(remove_specified_punctuation)

def str_lower(loc_text_in):
    if pd.isna(loc_text_in):
        return loc_text_in
    return loc_text_in.lower()

def simplify_text(loc_text):
    simpler_dict = {
        "night stand": "nightstand",
        "besides bed": "beside the bed",
    }
    if pd.isna(loc_text):
        return loc_text
    for k, v in simpler_dict.items():
        if k in loc_text:
            loc_text = loc_text.replace(k, v)
    return loc_text

def standardize(loc_text_in, std_loc_dict):
    loc_text_out = loc_text_in
    for k, v in std_loc_dict.items():
        if loc_text_in in v:
            loc_text_out = k
    return loc_text_out

# ==========================================
# STANDARDISATION LOGIC: YEAR 3 vs. YEAR 4
# ==========================================
# The location cleaning pipeline operates in two sequential passes, colloquially 
# referred to as "Year 3" and "Year 4" based on the project's historical phases:
# 
# 1. Year 3 (Legacy Pass): Applies exact-match, hardcoded dictionary mappings. 
#    This handles common free-text entries observed in the early stages of the 
#    study (e.g., exactly mapping "bed room" -> "bedroom").
#
# 2. Year 4 (Final Pass): Applies dynamic sub-string replacement, formatting, 
#    and regex-style cleaning. This handles free-text entries observed later 
#    in the study (e.g., finding "book shelf" inside a longer sentence and 
#    standardizing it to "bookshelf").
# All string replacements are done to consolidate 2 or more highly similar
# location strings.

def apply_year3_rules(loc_text):
    """Applies all standardizations that were established during year 3."""
    loc = strip_white_punc(loc_text)
    loc = str_lower(loc)
    loc = simplify_text(loc)
    loc = standardize(loc, std_loc_y3)
    return loc

def apply_year4_rules(loc_text):
    """
    Applies new standardizations added for year 4. 
    Runs after year 3 rules have already been applied.
    """
    # Year 4 Rule: Map missing values to "location not provided"
    if pd.isna(loc_text):
        return "location not provided"
        
    loc = str(loc_text).strip()
    
    # Year 4 Rule: Map empty or "nan" strings to "location not provided"
    if loc.lower() in ["", "nan"]:
        return "location not provided"
    
    # Year 4 Rule: Map generic "not provided" to the standardized "location not provided"
    # Ensure we don't accidentally turn "location not provided" into "location location not provided"
    if loc == "not provided":
        loc = "location not provided"

    # Year 4 Rule: Sub-string replacements
    # pattern : replacement pattern
    replacements = {
        "book shelf": "bookshelf",
        "window sill": "windowsill",
        "sun room": "sunroom",

        "home office - bedroom": "home office / bedroom",
        "homeoffice": "home office",
        "home office room": "home office",

        "living roon": "living room",
        "living rom": "living room",
    
        "tv-stand": "tv stand",
        "tv stand living room": "tv stand in living room",
        "television room": "tv room",
    
        "nightstand, bedroom": "nightstand in bedroom",
        "nightstand bedroom": "nightstand in bedroom",
        "on nightstand in bedroom": "nightstand in bedroom",
        "on nightstand in the bedroom": "nightstand in bedroom",
    
        "on an end tablet": "on an end table"
    }
    
    for old_str, new_str in replacements.items():
        if old_str in loc:
            loc = loc.replace(old_str, new_str)
                
    # Year 4 Rule: Standardize whitespace around slash-separated lists
    if "/" in loc:
        parts = [p.strip() for p in loc.split("/")]
        # Reordering is commented out because it can confuse cases where the first word 
        # is a global description, such as "combined bedroom / den"
        # parts.sort()
        loc = " / ".join(parts)
        
    # Year 4 Rule: Replace double spaces with single space
    while "  " in loc:
        loc = loc.replace("  ", " ")
        
    return loc

def analyze_locations(df, orig_col, y3_col, y4_col=None, show_locs=False):
    """Generates a comparative summary of unique locations before and after cleaning.
    
    Analyzes the 'orig_location' and 'location' columns in the provided DataFrame 
    to calculate the reduction in unique string variations. If requested, it also 
    prints a sorted list of the final standardized locations and their frequencies.
    
    Args:
        df (pd.DataFrame): The DataFrame containing 'orig_location' and 'location' columns.
        show_locs (bool): If True, prints the full list of resulting unique locations.
    """
    n_orig = df[orig_col].nunique()
    n_y3 = df[y3_col].nunique()
    n_y4 = df[y4_col].nunique() if y4_col else None
    
    def print_summary():
        print(f"Unique locations before standardization: {n_orig}")
        print(f"Unique locations after Year 3 rules: {n_y3}")
        if n_y4 is not None:
            print(f"Unique locations after Year 4 rules: {n_y4}")
            print(f"Total reduction in unique locations: {n_orig - n_y4}")
        else:
            print(f"Total reduction in unique locations: {n_orig - n_y3}")
            
    print(f"\n--- Location Analysis Summary ---")
    print_summary()
    print("---------------------------------")
    
    if show_locs:
        print("\nPost-standardization locations and their occurrences:")
        final_col = y4_col if y4_col else y3_col
        loc_counts = df[final_col].value_counts(dropna=False)
        
        # Sort alphabetically by location name (converting to string to safely handle NaN)
        sorted_items = sorted(loc_counts.items(), key=lambda x: str(x[0]))
        
        for loc, count in sorted_items:
            print(f"{count:>4} - {loc}")
            
        print("\n--- Location Analysis Summary (Repeated) ---")
        print_summary()
        print("--------------------------------------------\n")

def main():
    parser = argparse.ArgumentParser(description="Standardize reported location data")
    parser.add_argument("--visit-table", required=True, help="Path to the visit table csv")
    parser.add_argument("--visit-table-revised", required=True, help="Path to save the revised visit table csv")
    parser.add_argument("--show-locs", action="store_true", help="Display list of standardized locations with occurrence counts")
    parser.add_argument("--no-year4-rules", action="store_true", help="Skip the year 4 standardization rules")
    args = parser.parse_args()

    f = args.visit_table
    f_out = args.visit_table_revised

    print(f"Reading: {f}")
    df = pd.read_csv(f)

    # Preserve the original location
    if 'dvenvlocn' not in df.columns:
        print("Error: 'dvenvlocn' column not found in the input CSV.")
        return

    df['orig_location'] = df['dvenvlocn']
    
    # Run the year3 standardization pass
    df['dvenvlocn_y3'] = df['orig_location'].apply(apply_year3_rules)

    # Run the year4 standardization pass if not skipped
    if not args.no_year4_rules:
        df['dvenvlocn'] = df['dvenvlocn_y3'].apply(apply_year4_rules)
        analyze_locations(df, 'orig_location', 'dvenvlocn_y3', 'dvenvlocn', show_locs=args.show_locs)
    else:
        df['dvenvlocn'] = df['dvenvlocn_y3']
        analyze_locations(df, 'orig_location', 'dvenvlocn_y3', show_locs=args.show_locs)
        
    df.drop(columns=['dvenvlocn_y3'], inplace=True)

    print(f"Saving to {f_out}")
    df.to_csv(f_out, index=False)
    print("Done")

if __name__ == '__main__':
    main()
