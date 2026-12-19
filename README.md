[README.md](https://github.com/user-attachments/files/36599906/README.md)
# criticalto-site

The landing page for **criticalto.ca**. It introduces CriticalTO and links to its five boards; it does not duplicate them.

| Board | Address | Repo |
|---|---|---|
| Toronto Infrastructure Intelligence | data.criticalto.ca | toronto-infrastructure |
| CSI Global | global.criticalto.ca | csi-global |
| Global Refinery Intelligence | fuel.criticalto.ca | refinery-intelligence |
| WaterWatch (Canada and New York) | waterwatch.criticalto.ca | waterwatch |
| PEI Infrastructure Intelligence | pei.criticalto.ca | pei-infrastructure |

`home/`, `about-1/`, `weeklyintelligencebriefs/`, `blog/` and `post/` redirect the old Wix addresses.

## Moving criticalto.ca from Wix to GitHub Pages

1. Create a public repo (suggested: `criticalto-site`) and upload everything here, including `CNAME`.
2. **Settings → Pages**: deploy from branch `main`, folder `/ (root)`.
3. At the DNS host for criticalto.ca, **write down every existing record first**. Keep untouched: the **Zoho MX and TXT records** (info@criticalto.ca) and the records for **data, global, fuel, waterwatch and pei**.
4. Change only the website records:
   - apex `criticalto.ca`: four **A** records → `185.199.108.153`, `185.199.109.153`, `185.199.110.153`, `185.199.111.153`
   - `www`: **CNAME** → `sargjones.github.io`
   - remove the old Wix records for the apex and `www` only.
5. Back in **Settings → Pages**, set custom domain `criticalto.ca`, wait for the check, tick **Enforce HTTPS**.
6. Test criticalto.ca, www.criticalto.ca, each board address, and an email to info@criticalto.ca.
7. Only then cancel Wix. If the domain is registered through Wix, keep or transfer the registration.
